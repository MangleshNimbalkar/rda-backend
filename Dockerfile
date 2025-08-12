# Use Python 3.9 slim image as base
FROM python:3.10-slim

# Install system dependencies
# RUN apt-get update && \
#     apt-get install -y --no-install-recommends \
#         build-essential \
#         libffi-dev \
#         libssl-dev \
#         default-libmysqlclient-dev \
#         gcc \
#         && rm -rf /var/lib/apt/lists/*

# Copy application code
COPY . /app

# Set working directory in container
WORKDIR /app

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Expose port
EXPOSE 5000

# Run the application
CMD ["python", "app.py"]
