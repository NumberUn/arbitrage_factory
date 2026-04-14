# =============================================================================
# Terraform — AWS EC2 Scout Servers (Tokyo + Frankfurt)
# Instance: t3.small (2 vCPU, 2GB RAM) — ~$15/month per region
# Storage: 30GB gp3 — ~$2.40/month per region
# Total: ~$35-36/month for both regions
#
# Tokyo (ap-northeast-1)    — primary, runs full stack INCLUDING telegram-bot
# Frankfurt (eu-central-1)  — replica, runs full stack EXCLUDING telegram-bot
#                              (the bot-exclusion is enforced at the
#                              docker-compose layer on the server, not here —
#                              infra is identical across regions)
# =============================================================================

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

# Default provider → Tokyo
provider "aws" {
  region = var.aws_region_tokyo
}

# Aliased provider → Frankfurt
provider "aws" {
  alias  = "frankfurt"
  region = var.aws_region_frankfurt
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------
variable "aws_region_tokyo" {
  default = "ap-northeast-1"
}

variable "aws_region_frankfurt" {
  default = "eu-central-1"
}

variable "instance_type" {
  # t3.small: 2 vCPU, 2GB RAM — enough for scout phase
  # Upgrade path: t3.medium (4GB) or c6g.medium (ARM, cheaper) when needed
  default = "t3.small"
}

variable "key_pair_name_tokyo" {
  description = "SSH key pair name in ap-northeast-1 (Tokyo)"
  type        = string
}

variable "key_pair_name_frankfurt" {
  description = "SSH key pair name in eu-central-1 (Frankfurt)"
  type        = string
}

variable "allowed_ssh_cidrs" {
  description = "CIDRs allowed to SSH (your IP)"
  type        = list(string)
  default     = ["0.0.0.0/0"] # CHANGE to your IP in production!
}

variable "project_name" {
  default = "arb-scout"
}

# ---------------------------------------------------------------------------
# Shared user_data (identical on both regions)
# ---------------------------------------------------------------------------
locals {
  user_data = <<-EOF
    #!/bin/bash
    set -euo pipefail

    # System updates
    apt-get update && apt-get upgrade -y

    # Install Docker
    curl -fsSL https://get.docker.com | bash
    usermod -aG docker ubuntu

    # Install Docker Compose v2
    apt-get install -y docker-compose-plugin

    # Install basic tools
    apt-get install -y htop iotop curl wget git jq unzip

    # Set timezone to UTC
    timedatectl set-timezone UTC

    # Enable NTP for accurate timestamps (critical for arb!)
    apt-get install -y chrony
    systemctl enable chrony
    systemctl start chrony

    # Kernel tuning for network-heavy workload
    cat >> /etc/sysctl.conf << 'SYSCTL'
    # TCP tuning for many concurrent WebSocket connections
    net.core.somaxconn = 4096
    net.ipv4.tcp_max_syn_backlog = 4096
    net.core.netdev_max_backlog = 4096
    net.ipv4.tcp_tw_reuse = 1
    net.ipv4.tcp_fin_timeout = 15
    # Increase file descriptors
    fs.file-max = 100000
    SYSCTL
    sysctl -p

    # Increase file descriptor limits
    cat >> /etc/security/limits.conf << 'LIMITS'
    * soft nofile 65535
    * hard nofile 65535
    LIMITS

    # Create app directory
    mkdir -p /opt/arb-system
    chown ubuntu:ubuntu /opt/arb-system

    echo "=== Setup complete ==="
  EOF
}

# ===========================================================================
# TOKYO (ap-northeast-1) — primary
# ===========================================================================

data "aws_vpc" "default_tokyo" {
  default = true
}

data "aws_subnets" "default_tokyo" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default_tokyo.id]
  }
}

data "aws_ami" "ubuntu_tokyo" {
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

resource "aws_security_group" "arb_scout_tokyo" {
  name_prefix = "${var.project_name}-tokyo-"
  vpc_id      = data.aws_vpc.default_tokyo.id

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = var.allowed_ssh_cidrs
    description = "SSH access"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "All outbound"
  }

  tags = {
    Name    = "${var.project_name}-tokyo-sg"
    Project = var.project_name
    Region  = "tokyo"
  }
}

resource "aws_instance" "arb_scout_tokyo" {
  ami                    = data.aws_ami.ubuntu_tokyo.id
  instance_type          = var.instance_type
  key_name               = var.key_pair_name_tokyo
  vpc_security_group_ids = [aws_security_group.arb_scout_tokyo.id]
  subnet_id              = data.aws_subnets.default_tokyo.ids[0]

  root_block_device {
    volume_size           = 200
    volume_type           = "gp3"
    iops                  = 3000
    throughput            = 125
    delete_on_termination = false
    encrypted             = true
  }

  user_data = local.user_data

  tags = {
    Name    = "${var.project_name}-tokyo"
    Project = var.project_name
    Region  = "tokyo"
    Role    = "primary" # runs telegram-bot
  }
}

resource "aws_eip" "arb_scout_tokyo" {
  instance = aws_instance.arb_scout_tokyo.id
  domain   = "vpc"

  tags = {
    Name    = "${var.project_name}-tokyo-eip"
    Project = var.project_name
    Region  = "tokyo"
  }
}

# ===========================================================================
# FRANKFURT (eu-central-1) — replica
# ===========================================================================

data "aws_vpc" "default_frankfurt" {
  provider = aws.frankfurt
  default  = true
}

data "aws_subnets" "default_frankfurt" {
  provider = aws.frankfurt
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default_frankfurt.id]
  }
}

data "aws_ami" "ubuntu_frankfurt" {
  provider    = aws.frankfurt
  most_recent = true
  owners      = ["099720109477"] # Canonical

  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }

  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

resource "aws_security_group" "arb_scout_frankfurt" {
  provider    = aws.frankfurt
  name_prefix = "${var.project_name}-frankfurt-"
  vpc_id      = data.aws_vpc.default_frankfurt.id

  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = var.allowed_ssh_cidrs
    description = "SSH access"
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "All outbound"
  }

  tags = {
    Name    = "${var.project_name}-frankfurt-sg"
    Project = var.project_name
    Region  = "frankfurt"
  }
}

resource "aws_instance" "arb_scout_frankfurt" {
  provider               = aws.frankfurt
  ami                    = data.aws_ami.ubuntu_frankfurt.id
  instance_type          = var.instance_type
  key_name               = var.key_pair_name_frankfurt
  vpc_security_group_ids = [aws_security_group.arb_scout_frankfurt.id]
  subnet_id              = data.aws_subnets.default_frankfurt.ids[0]

  root_block_device {
    volume_size           = 200
    volume_type           = "gp3"
    iops                  = 3000
    throughput            = 125
    delete_on_termination = false
    encrypted             = true
  }

  user_data = local.user_data

  tags = {
    Name    = "${var.project_name}-frankfurt"
    Project = var.project_name
    Region  = "frankfurt"
    Role    = "replica" # NO telegram-bot (enforced at docker-compose layer)
  }
}

resource "aws_eip" "arb_scout_frankfurt" {
  provider = aws.frankfurt
  instance = aws_instance.arb_scout_frankfurt.id
  domain   = "vpc"

  tags = {
    Name    = "${var.project_name}-frankfurt-eip"
    Project = var.project_name
    Region  = "frankfurt"
  }
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------
output "tokyo_server_ip" {
  value = aws_eip.arb_scout_tokyo.public_ip
}

output "tokyo_ssh_command" {
  value = "ssh -i ~/.ssh/${var.key_pair_name_tokyo}.pem ubuntu@${aws_eip.arb_scout_tokyo.public_ip}"
}

output "tokyo_instance_id" {
  value = aws_instance.arb_scout_tokyo.id
}

output "frankfurt_server_ip" {
  value = aws_eip.arb_scout_frankfurt.public_ip
}

output "frankfurt_ssh_command" {
  value = "ssh -i ~/.ssh/${var.key_pair_name_frankfurt}.pem ubuntu@${aws_eip.arb_scout_frankfurt.public_ip}"
}

output "frankfurt_instance_id" {
  value = aws_instance.arb_scout_frankfurt.id
}

output "monthly_cost_estimate" {
  value = "~$35-36/month total (2x t3.small + 2x 30GB gp3 + 2x EIP)"
}
