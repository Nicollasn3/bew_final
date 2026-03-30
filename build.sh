#!/usr/bin/env bash
set -e

if [ -z "$1" ]; then
    echo "Uso: bash build.sh <docker-hub-repo>"
    echo "  Ex: bash build.sh usuario/ocr-worker"
    echo ""
    echo "Pre-requisitos:"
    echo "  1. Docker instalado e logado (docker login)"
    echo "  2. Conta no Docker Hub"
    echo ""
    echo "Depois do push, no RunPod:"
    echo "  1. Criar Network Volume no datacenter desejado"
    echo "  2. Gerar S3 API Key em Settings"
    echo "  3. Criar Endpoint Serverless:"
    echo "     - Container Image: <docker-hub-repo>:latest"
    echo "     - Anexar o Network Volume"
    echo "     - Max Workers: 10-20 (ajustar conforme necessidade)"
    echo "     - GPU: nao necessario (OCR roda em CPU)"
    exit 1
fi

REPO="$1"
TAG="${2:-latest}"
IMAGE="${REPO}:${TAG}"

echo "=== Build da imagem Docker ==="
echo "Imagem: ${IMAGE}"
echo ""

docker build -t "$IMAGE" .

echo ""
echo "=== Push para Docker Hub ==="
docker push "$IMAGE"

echo ""
echo "========================================="
echo "  Imagem publicada: ${IMAGE}"
echo "========================================="
echo ""
echo "Proximos passos no RunPod:"
echo "  1. Acesse https://www.runpod.io/console/serverless"
echo "  2. Crie um novo Endpoint com a imagem: ${IMAGE}"
echo "  3. Em Advanced, anexe o Network Volume"
echo "  4. Configure Max Workers (recomendado: 10-20)"
echo "  5. Copie o Endpoint ID e configure no .env"
