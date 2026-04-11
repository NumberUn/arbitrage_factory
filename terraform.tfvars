# AWS регион
aws_region = "eu-central-1"  # или ваш регион (например, us-east-1)

# KMS Key ID (customer-managed)
# Можно использовать ARN или ID ключа
kms_key_id = "arn:aws:kms:eu-central-1:123456789012:key/12345678-1234-1234-1234-123456789012"
# или просто ID:
# kms_key_id = ""

# AWS Profile (если используете несколько профилей в ~/.aws/config)
aws_profile = "default"

# Учетные данные (опционально, если не используете AWS CLI профиль)
# aws_access_key_id = "AKIA..."
# aws_secret_access_key = "..."

# Параметры для использования KMS
use_kms_encryption = true
kms_deletion_window = 7  # дней до удаления ключа

# Другие параметры вашего проекта
environment = "production"
project_name = "my-project"
