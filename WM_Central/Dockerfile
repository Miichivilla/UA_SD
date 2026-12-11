FROM python:3.10-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PYTHONUNBUFFERED=1
# Puerto de los sockets SEGUROS (TLS) con los WM_WS_M. El certificado se genera al arrancar en certs/
EXPOSE 5050 3000
CMD ["python", "WM_Central.py"]