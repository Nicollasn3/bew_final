import sys
import os
import tempfile
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed

import PIL.Image
PIL.Image.MAX_IMAGE_PIXELS = None

import pytesseract
from pdf2image import convert_from_path, pdfinfo_from_path
from tqdm import tqdm

CHUNK_SIZE = 20


def ocr_page(img_path, lang):
    text = pytesseract.image_to_string(img_path, lang=lang)
    return text.strip()


MAX_PIXELS = 3000


def convert_chunk(pdf_path, first_page, last_page, dpi, tmpdir):
    """Converte um bloco de páginas de um PDF em imagens PNG."""
    images = convert_from_path(
        str(pdf_path), dpi=dpi,
        first_page=first_page, last_page=last_page,
        thread_count=2,
        size=(MAX_PIXELS, None),
    )
    saved = []
    for i, img in enumerate(images):
        page_num = first_page + i
        img_path = os.path.join(tmpdir, f"{pdf_path.stem}_page_{page_num}.png")
        img.save(img_path, "PNG")
        saved.append((img_path, pdf_path, page_num))
    return saved


OUTPUT_DIR = Path(__file__).parent / "data_md"


def process_multiple_pdfs(pdf_paths, lang="por+eng", dpi=250):
    num_workers = os.cpu_count() - 1 or 1

    with tempfile.TemporaryDirectory() as tmpdir:
        # Fase 1: descobrir total de páginas de cada PDF
        pdf_info = []
        for p in pdf_paths:
            p = Path(p)
            if not p.exists():
                print(f"Arquivo não encontrado: {p}")
                continue
            info = pdfinfo_from_path(str(p))
            total = info["Pages"]
            pdf_info.append((p, total))
            print(f"  {p.name}: {total} páginas")

        # Criar chunks (blocos de CHUNK_SIZE páginas) para TODOS os PDFs
        chunks = []
        for pdf_path, total in pdf_info:
            for start in range(1, total + 1, CHUNK_SIZE):
                end = min(start + CHUNK_SIZE - 1, total)
                chunks.append((pdf_path, start, end))

        total_pages = sum(t for _, t in pdf_info)
        conv_workers = min(num_workers, len(chunks))
        print(f"\n{total_pages} páginas em {len(chunks)} blocos. "
              f"Convertendo com {conv_workers} workers...\n")

        # Fase 2: converter todos os chunks em paralelo
        all_tasks = []
        page_totals = {p: t for p, t in pdf_info}

        with ThreadPoolExecutor(max_workers=conv_workers) as pool:
            futures = {
                pool.submit(convert_chunk, pdf, start, end, dpi, tmpdir): (pdf, start, end)
                for pdf, start, end in chunks
            }
            bar = tqdm(as_completed(futures), total=len(chunks),
                       desc="  Conversão", unit="bloco",
                       bar_format="{l_bar}{bar:30}{r_bar}")
            for future in bar:
                pdf, start, end = futures[future]
                saved = future.result()
                for img_path, pdf_path, page_num in saved:
                    all_tasks.append((img_path, pdf_path, page_num, page_totals[pdf_path]))
                bar.set_postfix_str(f"{pdf.name} p.{start}-{end}")

        # Fase 3: OCR em paralelo
        print(f"\nOCR com {num_workers} workers...\n")
        results = {}

        with ProcessPoolExecutor(max_workers=num_workers) as executor:
            futures = {
                executor.submit(ocr_page, img_path, lang): (pdf_path, page_num, total)
                for img_path, pdf_path, page_num, total in all_tasks
            }
            bar = tqdm(as_completed(futures), total=total_pages,
                       desc="  OCR", unit="pág",
                       bar_format="{l_bar}{bar:30}{r_bar}")
            for future in bar:
                pdf_path, page_num, total = futures[future]
                text = future.result()
                results.setdefault(pdf_path, {})[page_num] = text
                bar.set_postfix_str(f"{pdf_path.name} p.{page_num}/{total}")

        # Fase 4: salvar cada PDF como .md na pasta data_md
        for pdf_path, pages in results.items():
            total = max(pages.keys())
            all_text = [f"## Página {i}\n\n{pages[i]}" for i in range(1, total + 1)]
            full_text = "\n\n---\n\n".join(all_text)
            relative = pdf_path.relative_to(DATA_DIR)
            output_path = OUTPUT_DIR / relative.with_suffix(".md")
            output_path.parent.mkdir(parents=True, exist_ok=True)
            output_path.write_text(full_text, encoding="utf-8")
            print(f"Salvo: {output_path}")


DATA_DIR = Path(__file__).parent / "data"
BATCH_SIZE = 208
TOTAL_BATCHES = 5


def get_all_pdfs():
    """Coleta todos os PDFs da pasta data, ordenados por caminho."""
    pdfs = sorted(DATA_DIR.rglob("*.pdf"), key=lambda p: str(p).lower())
    return pdfs


if __name__ == "__main__":
    if len(sys.argv) < 2 or not sys.argv[1].isdigit():
        print(f"Uso: python3 ocr.py <lote 1-{TOTAL_BATCHES}>")
        print(f"  Cada lote processa {BATCH_SIZE} arquivos da pasta '{DATA_DIR.name}/'")
        print()
        for i in range(1, TOTAL_BATCHES + 1):
            start = (i - 1) * BATCH_SIZE
            end = i * BATCH_SIZE
            print(f"  python3 ocr.py {i}  →  arquivos {start + 1} a {end}")
        sys.exit(1)

    batch_num = int(sys.argv[1])
    if batch_num < 1 or batch_num > TOTAL_BATCHES:
        print(f"Erro: lote deve ser entre 1 e {TOTAL_BATCHES}.")
        sys.exit(1)

    all_pdfs = get_all_pdfs()
    total_found = len(all_pdfs)
    print(f"Total de PDFs encontrados em '{DATA_DIR}': {total_found}")

    start_idx = (batch_num - 1) * BATCH_SIZE
    end_idx = min(batch_num * BATCH_SIZE, total_found)
    batch_pdfs = all_pdfs[start_idx:end_idx]

    if not batch_pdfs:
        print(f"Lote {batch_num} está vazio (nenhum arquivo no intervalo {start_idx + 1}-{end_idx}).")
        sys.exit(0)

    print(f"\n=== LOTE {batch_num}/{TOTAL_BATCHES} ===")
    print(f"Processando arquivos {start_idx + 1} a {end_idx} ({len(batch_pdfs)} PDFs)\n")

    process_multiple_pdfs(batch_pdfs)