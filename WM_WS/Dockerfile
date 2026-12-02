FROM python:3.10-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PYTHONUNBUFFERED=1
#   python WM_WS_M.py --port 6000 --central HOST:PUERTO --registry https://HOST:PUERTO --id WS01 --location "Alicante"
#   python WM_WS_E.py --kafka HOST:PUERTO --monitor HOST:6000
CMD ["python", "WM_WS_M.py", "--help"]
