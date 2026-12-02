FROM python:3.10-slim
WORKDIR /app
COPY . .
ENV PYTHONUNBUFFERED=1
#   docker run -it --rm -v "$PWD:/app/conf" -e WM_W_CONFIG=conf/wm_w_config.json -e WM_W_CITIES=conf/ciudades.txt wm_w
CMD ["python", "WM_W.py"]
