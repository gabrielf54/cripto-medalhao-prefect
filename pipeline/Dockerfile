# Mesma versão do Prefect server: versões diferentes podem ser incompatíveis.
FROM prefecthq/prefect:3.7.6-python3.12

WORKDIR /opt/pipeline
ENV PYTHONPATH=/opt/pipeline \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# O código vai dentro da imagem: mudou o código, refaça o build.
COPY cripto/ ./cripto/
COPY flows/ ./flows/
COPY tests/ ./tests/
COPY deploy.py .

CMD ["prefect", "worker", "start", "--pool", "cripto"]
