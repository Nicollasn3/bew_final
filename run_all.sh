#!/usr/bin/env bash
set -e

if [ ! -f .env ]; then
    echo "Erro: arquivo .env nao encontrado."
    echo "Copie .env.example para .env e preencha as variaveis."
    echo "  cp .env.example .env"
    exit 1
fi

echo "Carregando variaveis de .env..."
set -a
source .env
set +a

echo ""
echo "========================================="
echo "  RunPod Serverless OCR - Execucao completa"
echo "========================================="
echo ""
echo "Endpoint: $RUNPOD_ENDPOINT_ID"
echo "Volume:   $RUNPOD_VOLUME_ID"
echo "S3:       $RUNPOD_S3_ENDPOINT"
echo ""
echo "PDFs ja estao no volume em /data/Doutrinas/"
echo "Markdowns serao salvos localmente em output/"
echo ""

python3 client.py all
