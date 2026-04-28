FROM python:3.11-slim

WORKDIR /app

# Copy the entire analyzer/ tree so funding_scout can `import
# funding_research.universe`.
COPY . /app/

RUN pip install --no-cache-dir -r /app/funding_scout/requirements.txt

WORKDIR /app/funding_scout

CMD ["python", "main.py"]
