"""
Client para processar PDFs via RunPod Serverless.

Os PDFs ja estao no Network Volume em /data/Doutrinas/.
Os markdowns serao gravados pelo worker em /data_md/.

Fases:
  1. run        Lista PDFs do volume via S3, dispara jobs e aguarda
  2. download   Baixa markdowns do volume para pasta local output/
  3. all        Executa run + download em sequencia

Uso:
  python client.py run         # Dispara jobs e aguarda
  python client.py download    # Baixa markdowns
  python client.py all         # Executa tudo

Variaveis de ambiente necessarias:
  RUNPOD_API_KEY          Chave da API RunPod
  RUNPOD_ENDPOINT_ID      ID do endpoint serverless
  RUNPOD_S3_ENDPOINT      URL do S3 API (ex: https://s3api-us-ca-2.runpod.io/)
  RUNPOD_S3_ACCESS_KEY    Access key do S3
  RUNPOD_S3_SECRET_KEY    Secret key do S3
  RUNPOD_VOLUME_ID        ID do network volume (usado como bucket)
"""

import json
import os
import sys
import time
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3
import requests
from tqdm import tqdm

BASE_DIR = Path(__file__).parent
OUTPUT_DIR = BASE_DIR / "output"
PROGRESS_FILE = BASE_DIR / "progress.json"

MAX_CONCURRENT_JOBS = 50
MAX_CONCURRENT_DOWNLOADS = 10
POLL_INTERVAL_BASE = 2.0
POLL_INTERVAL_MAX = 30.0


def get_env(name):
    val = os.environ.get(name)
    if not val:
        print(f"Erro: variavel de ambiente {name} nao definida.")
        sys.exit(1)
    return val


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=get_env("RUNPOD_S3_ENDPOINT"),
        aws_access_key_id=get_env("RUNPOD_S3_ACCESS_KEY"),
        aws_secret_access_key=get_env("RUNPOD_S3_SECRET_KEY"),
    )


def list_pdfs_on_volume(s3, bucket):
    """Lista todos os PDFs no volume sob o prefixo data/."""
    pdfs = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix="data/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.lower().endswith(".pdf"):
                rel = key[len("data/"):]
                pdfs.append(rel)
    return sorted(pdfs, key=str.lower)


def load_progress():
    if PROGRESS_FILE.exists():
        return json.loads(PROGRESS_FILE.read_text(encoding="utf-8"))
    return {"jobs": {}, "downloaded": []}


def save_progress(progress):
    PROGRESS_FILE.write_text(
        json.dumps(progress, ensure_ascii=False, indent=2), encoding="utf-8"
    )


# ---------------------------------------------------------------------------
# Fase 1: Disparo de jobs + polling
# ---------------------------------------------------------------------------

def submit_job(session, endpoint_url, headers, rel):
    payload = {"input": {"file_path": rel}}
    resp = session.post(
        f"{endpoint_url}/run", json=payload, headers=headers, timeout=30
    )
    resp.raise_for_status()
    return resp.json()["id"]


def check_job(session, endpoint_url, headers, job_id):
    resp = session.get(
        f"{endpoint_url}/status/{job_id}", headers=headers, timeout=30
    )
    resp.raise_for_status()
    data = resp.json()
    return data.get("status"), data.get("output")


def phase_run():
    print("\n=== FASE 1: Listando PDFs no volume e disparando jobs ===\n")

    api_key = get_env("RUNPOD_API_KEY")
    endpoint_id = get_env("RUNPOD_ENDPOINT_ID")
    endpoint_url = f"https://api.runpod.ai/v2/{endpoint_id}"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }

    s3 = get_s3_client()
    bucket = get_env("RUNPOD_VOLUME_ID")

    print("Listando PDFs no Network Volume...")
    all_pdfs = list_pdfs_on_volume(s3, bucket)
    print(f"Encontrados: {len(all_pdfs)} PDFs\n")

    if not all_pdfs:
        print("Nenhum PDF encontrado no volume em data/.")
        return

    progress = load_progress()
    jobs = progress.get("jobs", {})

    already_done = {
        rel for rel, info in jobs.items() if info.get("status") == "COMPLETED"
    }
    already_failed = {
        rel for rel, info in jobs.items() if info.get("status") == "FAILED"
    }
    pending_poll = {
        rel: info["job_id"]
        for rel, info in jobs.items()
        if info.get("status") not in ("COMPLETED", "FAILED") and info.get("job_id")
    }

    to_submit = [rel for rel in all_pdfs if rel not in jobs]

    print(
        f"Total: {len(all_pdfs)} | Concluidos: {len(already_done)} | "
        f"Falharam: {len(already_failed)} | Aguardando: {len(pending_poll)} | "
        f"A submeter: {len(to_submit)}"
    )

    session = requests.Session()

    if to_submit:
        print(f"\nSubmetendo {len(to_submit)} jobs...")
        with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_JOBS) as pool:
            futures = {
                pool.submit(submit_job, session, endpoint_url, headers, rel): rel
                for rel in to_submit
            }
            bar = tqdm(
                as_completed(futures), total=len(to_submit), desc="Submit", unit="job"
            )
            for future in bar:
                rel = futures[future]
                try:
                    job_id = future.result()
                    jobs[rel] = {"job_id": job_id, "status": "IN_QUEUE"}
                    pending_poll[rel] = job_id
                    progress["jobs"] = jobs
                    save_progress(progress)
                except Exception as e:
                    print(f"\nErro ao submeter {rel}: {e}")
                    jobs[rel] = {"status": "SUBMIT_FAILED", "error": str(e)}
                    progress["jobs"] = jobs
                    save_progress(progress)

    if not pending_poll:
        print("Nenhum job pendente.")
        return

    print(f"\nAguardando {len(pending_poll)} jobs...")
    bar = tqdm(total=len(pending_poll), desc="Processando", unit="pdf")
    interval = POLL_INTERVAL_BASE

    while pending_poll:
        time.sleep(interval)
        done_this_round = []

        for rel, job_id in list(pending_poll.items()):
            try:
                status, output = check_job(session, endpoint_url, headers, job_id)
            except Exception:
                continue

            if status == "COMPLETED":
                jobs[rel]["status"] = "COMPLETED"
                jobs[rel]["output"] = output
                done_this_round.append(rel)
            elif status == "FAILED":
                jobs[rel]["status"] = "FAILED"
                jobs[rel]["output"] = output
                done_this_round.append(rel)

        for rel in done_this_round:
            pending_poll.pop(rel, None)
            bar.update(1)
            bar.set_postfix_str(f"restam {len(pending_poll)}")

        progress["jobs"] = jobs
        save_progress(progress)

        if done_this_round:
            interval = POLL_INTERVAL_BASE
        else:
            interval = min(interval * 1.5, POLL_INTERVAL_MAX)

    bar.close()

    ok = sum(1 for v in jobs.values() if v.get("status") == "COMPLETED")
    fail = sum(
        1 for v in jobs.values() if v.get("status") in ("FAILED", "SUBMIT_FAILED")
    )
    print(f"\nResultado: {ok} concluidos, {fail} falharam de {len(jobs)} total.")


# ---------------------------------------------------------------------------
# Fase 2: Download
# ---------------------------------------------------------------------------

def download_file(s3, bucket, s3_key, local_path):
    local_path.parent.mkdir(parents=True, exist_ok=True)
    s3.download_file(bucket, s3_key, str(local_path))
    return str(local_path)


def phase_download():
    print("\n=== FASE 2: Download dos markdowns ===\n")

    s3 = get_s3_client()
    bucket = get_env("RUNPOD_VOLUME_ID")
    progress = load_progress()
    jobs = progress.get("jobs", {})
    already_dl = set(progress.get("downloaded", []))

    to_download = []
    for rel, info in jobs.items():
        if info.get("status") != "COMPLETED":
            continue
        output = info.get("output", {})
        out_path = output.get("output_path") if isinstance(output, dict) else None
        if not out_path or rel in already_dl:
            continue
        to_download.append((rel, out_path))

    print(
        f"Concluidos: {sum(1 for v in jobs.values() if v.get('status')=='COMPLETED')} | "
        f"Ja baixados: {len(already_dl)} | A baixar: {len(to_download)}"
    )

    if not to_download:
        print("Nada a baixar.")
        return

    with ThreadPoolExecutor(max_workers=MAX_CONCURRENT_DOWNLOADS) as pool:
        futures = {}
        for rel, out_path in to_download:
            s3_key = f"data_md/{out_path}"
            local_path = OUTPUT_DIR / out_path
            futures[pool.submit(download_file, s3, bucket, s3_key, local_path)] = rel

        bar = tqdm(
            as_completed(futures), total=len(to_download), desc="Download", unit="md"
        )
        for future in bar:
            rel = futures[future]
            try:
                local = future.result()
                progress.setdefault("downloaded", []).append(rel)
                save_progress(progress)
                bar.set_postfix_str(Path(local).name[:40])
            except Exception as e:
                print(f"\nErro ao baixar {rel}: {e}")

    print(f"\nDownload concluido. Markdowns salvos em: {OUTPUT_DIR}")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

COMMANDS = {
    "run": phase_run,
    "download": phase_download,
}


def phase_all():
    phase_run()
    phase_download()


def main():
    if len(sys.argv) < 2 or sys.argv[1] not in (*COMMANDS, "all"):
        print("Uso: python client.py <comando>")
        print()
        print("Comandos:")
        print("  run        Dispara jobs e aguarda conclusao")
        print("  download   Baixa markdowns do Network Volume")
        print("  all        Executa run + download")
        print()
        print("Os PDFs ja devem estar no volume em /data/Doutrinas/")
        print()
        print("Variaveis de ambiente necessarias:")
        print("  RUNPOD_API_KEY, RUNPOD_ENDPOINT_ID,")
        print("  RUNPOD_S3_ENDPOINT, RUNPOD_S3_ACCESS_KEY,")
        print("  RUNPOD_S3_SECRET_KEY, RUNPOD_VOLUME_ID")
        sys.exit(1)

    cmd = sys.argv[1]
    if cmd == "all":
        phase_all()
    else:
        COMMANDS[cmd]()


if __name__ == "__main__":
    main()
