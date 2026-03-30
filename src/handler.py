import os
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

CHUNK_SIZE = 20
MAX_PIXELS = 3000
DPI = 250
LANG = "por+eng"


def ocr_page(img_path, lang):
    return pytesseract.image_to_string(img_path, lang=lang).strip()


def convert_chunk(pdf_path, first_page, last_page, dpi, tmpdir):
    images = convert_from_path(
        str(pdf_path), dpi=dpi,
        first_page=first_page, last_page=last_page,
        thread_count=2,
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
    info = pdfinfo_from_path(str(pdf_path))
    total_pages = info["Pages"]

    chunks = []
    for start in range(1, total_pages + 1, CHUNK_SIZE):
        end = min(start + CHUNK_SIZE - 1, total_pages)
        chunks.append((start, end))

    num_workers = max(1, (os.cpu_count() or 2) - 1)

    with tempfile.TemporaryDirectory() as tmpdir:
        all_tasks = []
        conv_workers = min(num_workers, len(chunks))

        with ThreadPoolExecutor(max_workers=conv_workers) as pool:
            futures = {
                pool.submit(convert_chunk, pdf_path, s, e, DPI, tmpdir): (s, e)
                for s, e in chunks
            }
            for future in as_completed(futures):
                for img_path, page_num in future.result():
                    all_tasks.append((img_path, page_num))

        pages = {}
        with ProcessPoolExecutor(max_workers=num_workers) as executor:
            futures = {
                executor.submit(ocr_page, img_path, LANG): page_num
                for img_path, page_num in all_tasks
            }
            for future in as_completed(futures):
                page_num = futures[future]
                pages[page_num] = future.result()

    all_text = [f"## Página {i}\n\n{pages[i]}" for i in sorted(pages.keys())]
    return "\n\n---\n\n".join(all_text), total_pages


def handler(job):
    job_input = job["input"]
    file_path = job_input.get("file_path")

    if not file_path:
        return {"error": "file_path is required"}

    pdf_full = INPUT_DIR / file_path
    if not pdf_full.exists():
        return {"error": f"File not found on volume: {file_path}"}

    try:
        markdown, total_pages = process_pdf(pdf_full)

        out_relative = Path(file_path).with_suffix(".md")
        output_full = OUTPUT_DIR / out_relative
        output_full.parent.mkdir(parents=True, exist_ok=True)
        output_full.write_text(markdown, encoding="utf-8")

        return {
            "status": "ok",
            "output_path": str(out_relative),
            "pages": total_pages,
        }
    except Exception as e:
        return {"error": str(e), "file_path": file_path}


runpod.serverless.start({"handler": handler})
