FROM python:3.12-alpine
RUN pip install --no-cache-dir pg8000==1.31.2
COPY shop.py /shop.py
ENTRYPOINT ["python", "-u", "/shop.py"]
