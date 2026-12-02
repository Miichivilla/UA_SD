FROM python:3.10-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PYTHONUNBUFFERED=1
# API REST sobre HTTPS (certificado autofirmado generado al arrancar en certs/)
EXPOSE 8443
CMD ["python", "WM_Registry.py"]
