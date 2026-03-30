import os
import time
import tempfile
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed

import PIL.Image
PIL.Image.MAX_IMAGE_PIXELS = None

import pytesseract
from pdf2image import convert_from_path, pdfinfo_from_path
import runpod

VOLUME_PATH = Path("/runpod-volume")
INPUT_DIR = VOLUME_PATH / "data"
OUTPUT_DIR = VOLUME_PATH / "data_md"

# --- cpu3c-32-64: 32 vCPUs, 64 GB RAM ---
CHUNK_SIZE = 10
MAX_PIXELS = 3000
DPI = 250
LANG = "por+eng"
CONV_WORKERS = 8       # threads para converter PDF -> imagem (poppler usa thread_count=4 interno)
OCR_WORKERS = 28       # processos para Tesseract (deixa 4 vCPUs livres pro sistema + conversão)


def ocr_page(args):
    img_path, lang = args
    return pytesseract.image_to_string(img_path, lang=lang).strip()


def convert_chunk(pdf_path, first_page, last_page, dpi, tmpdir):
    images = convert_from_path(
        str(pdf_path), dpi=dpi,
        first_page=first_page, last_page=last_page,
        thread_count=4,
        size=(MAX_PIXELS, None),
    )
    saved = []
    for i, img in enumerate(images):
        page_num = first_page + i
        img_path = os.path.join(tmpdir, f"page_{page_num}.png")
        img.save(img_path, "PNG")
        saved.append((img_path, page_num))
    return saved


def process_pdf(pdf_path):
    pdf_path = Path(pdf_path)
    t0 = time.time()

    info = pdfinfo_from_path(str(pdf_path))
    total_pages = info["Pages"]
    print(f"  [{pdf_path.name}] {total_pages} páginas | conv={CONV_WORKERS}t ocr={OCR_WORKERS}p", flush=True)

    chunks = []
    for start in range(1, total_pages + 1, CHUNK_SIZE):
        end = min(start + CHUNK_SIZE - 1, total_pages)
        chunks.append((start, end))

    name = pdf_path.name

    with tempfile.TemporaryDirectory(dir="/tmp") as tmpdir:
        all_tasks = []
        conv_w = min(CONV_WORKERS, len(chunks))
        converted = 0

        t1 = time.time()
        with ThreadPoolExecutor(max_workers=conv_w) as pool:
            futures = {
                pool.submit(convert_chunk, pdf_path, s, e, DPI, tmpdir): (s, e)
                for s, e in chunks
            }
            for future in as_completed(futures):
                for img_path, page_num in future.result():
                    all_tasks.append((img_path, page_num))
                    converted += 1
                if converted % 20 == 0 or converted == total_pages:
                    print(f"  [{name}] Conversão: {converted}/{total_pages} páginas...", flush=True)
        print(f"  [{name}] Conversão concluída: {time.time() - t1:.1f}s ({len(all_tasks)} imagens)", flush=True)

        pages = {}
        t2 = time.time()
        ocr_w = min(OCR_WORKERS, len(all_tasks))
        done_ocr = 0
        with ProcessPoolExecutor(max_workers=ocr_w) as executor:
            futures = {
                executor.submit(ocr_page, (img_path, LANG)): page_num
                for img_path, page_num in all_tasks
            }
            for future in as_completed(futures):
                page_num = futures[future]
                pages[page_num] = future.result()
                done_ocr += 1
                if done_ocr % 20 == 0 or done_ocr == total_pages:
                    elapsed = time.time() - t2
                    rate = done_ocr / elapsed if elapsed > 0 else 0
                    eta = (total_pages - done_ocr) / rate if rate > 0 else 0
                    print(f"  [{name}] OCR: {done_ocr}/{total_pages} páginas ({rate:.1f} pág/s, ETA {eta:.0f}s)", flush=True)
        print(f"  [{name}] OCR concluído: {time.time() - t2:.1f}s", flush=True)

    all_text = [f"## Página {i}\n\n{pages[i]}" for i in sorted(pages.keys())]
    print(f"  [{name}] DONE — {total_pages} páginas em {time.time() - t0:.1f}s", flush=True)
    return "\n\n---\n\n".join(all_text), total_pages


def handler(job):
    job_input = job["input"]
    file_path = job_input.get("file_path")

    if not file_path:
        return {"error": "file_path is required"}

    pdf_full = INPUT_DIR / file_path
    print(f"\n{'='*60}", flush=True)
    print(f"  JOB INICIADO: {file_path}", flush=True)
    print(f"{'='*60}", flush=True)

    if not pdf_full.exists():
        print(f"  ERRO: arquivo não encontrado no volume: {file_path}", flush=True)
        return {"error": f"File not found on volume: {file_path}"}

    try:
        markdown, total_pages = process_pdf(pdf_full)

        out_relative = Path(file_path).with_suffix(".md")
        output_full = OUTPUT_DIR / out_relative
        output_full.parent.mkdir(parents=True, exist_ok=True)
        output_full.write_text(markdown, encoding="utf-8")

        print(f"  JOB CONCLUÍDO: {file_path} → {out_relative} ({total_pages} páginas)", flush=True)
        return {
            "status": "ok",
            "output_path": str(out_relative),
            "pages": total_pages,
        }
    except Exception as e:
        print(f"  JOB FALHOU: {file_path} — {e}", flush=True)
        return {"error": str(e), "file_path": file_path}


runpod.serverless.start({"handler": handler})
