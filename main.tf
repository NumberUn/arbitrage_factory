# =============================================================================
# Terraform — AWS EC2 Scout Server (Tokyo)
# Instance: t3.small (2 vCPU, 2GB RAM) — ~$15/month
# Storage: 30GB gp3 — ~$2.40/month
# Total: ~$17-18/month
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

provider "aws" {
  region = var.aws_region
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------
variable "aws_region" {
  default = "ap-northeast-1"
}

variable "instance_type" {
  # t3.small: 2 vCPU, 2GB RAM — enough for scout phase
  # Upgrade path: t3.medium (4GB) or c6g.medium (ARM, cheaper) when needed
  default = "t3.small"
}

variable "key_pair_name" {
  description = "SSH key pair name (must exist in AWS)"
  type        = string
}

variable "allowed_ssh_cidrs" {
  description = "CIDRs allowed to SSH (your IP)"
  type        = list(string)
  default     = ["0.0.0.0/0"]  # CHANGE to your IP in production!
}

variable "project_name" {
  default = "arb-scout"
}

# ---------------------------------------------------------------------------
# VPC — use default VPC for simplicity
# ---------------------------------------------------------------------------
data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
}

# ---------------------------------------------------------------------------
# Security Group
# ---------------------------------------------------------------------------
resource "aws_security_group" "arb_scout" {
  name_prefix = "${var.project_name}-"
  vpc_id      = data.aws_vpc.default.id

  # SSH
  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = var.allowed_ssh_cidrs
    description = "SSH access"
  }

  # All outbound (needed for exchange APIs, Docker Hub, etc.)
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
    description = "All outbound"
  }

  tags = {
    Name    = "${var.project_name}-sg"
    Project = var.project_name
  }
}

# ---------------------------------------------------------------------------
# AMI — Ubuntu 24.04 LTS (ARM for t4g or x86 for t3)
# ---------------------------------------------------------------------------
data "aws_ami" "ubuntu" {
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

# ---------------------------------------------------------------------------
# EC2 Instance
# ---------------------------------------------------------------------------
resource "aws_instance" "arb_scout" {
  ami                    = data.aws_ami.ubuntu.id
  instance_type          = var.instance_type
  key_name               = var.key_pair_name
  vpc_security_group_ids = [aws_security_group.arb_scout.id]
  subnet_id              = data.aws_subnets.default.ids[0]

  root_block_device {
    volume_size           = 30      # GB — enough for 30 days of snapshots
    volume_type           = "gp3"
    iops                  = 3000    # gp3 baseline
    throughput            = 125     # MB/s baseline
    delete_on_termination = false   # keep data if instance is terminated
    encrypted             = true
  }

  # Spot instance for additional savings (~70% cheaper)
  # Comment out for on-demand if you need guaranteed uptime
  # instance_market_options {
  #   market_type = "spot"
  #   spot_options {
  #     max_price          = "0.01"  # ~$7/month cap
  #     spot_instance_type = "persistent"
  #   }
  # }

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

  tags = {
    Name    = "${var.project_name}-server"
    Project = var.project_name
  }
}

# ---------------------------------------------------------------------------
# Elastic IP — stable IP for the server
# ---------------------------------------------------------------------------
resource "aws_eip" "arb_scout" {
  instance = aws_instance.arb_scout.id
  domain   = "vpc"

  tags = {
    Name    = "${var.project_name}-eip"
    Project = var.project_name
  }
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------
output "server_ip" {
  value = aws_eip.arb_scout.public_ip
}

output "ssh_command" {
  value = "ssh -i ~/.ssh/${var.key_pair_name}.pem ubuntu@${aws_eip.arb_scout.public_ip}"
}

output "instance_id" {
  value = aws_instance.arb_scout.id
}

output "monthly_cost_estimate" {
  value = "~$17-18/month (t3.small + 30GB gp3 + EIP)"
}
