variable "cloud" {
  description = "Name of the entry in clouds.yaml."
  type        = string
}

variable "name_prefix" {
  description = "Prefix for every resource name."
  type        = string
  default     = "iot-pipeline"
}

variable "image_name" {
  description = "Ubuntu image to boot."
  type        = string
  default     = "CC-Ubuntu22.04"
}

variable "flavor_name" {
  description = "Instance size."
  type        = string
  default     = "m1.medium"
}

variable "network_name" {
  description = "Existing tenant network that the nodes join."
  type        = string
}

variable "external_network_name" {
  description = "Network that provides floating IPs."
  type        = string
  default     = "public"
}

variable "worker_count" {
  description = "Number of Kubernetes worker nodes."
  type        = number
  default     = 3

  validation {
    condition     = var.worker_count >= 0 && var.worker_count <= 10
    error_message = "worker_count must be between 0 and 10."
  }
}

variable "ssh_public_key_path" {
  description = "Public key to install on the nodes."
  type        = string
}

variable "ssh_private_key_path" {
  description = "Matching private key. Only its path is written to the Ansible inventory."
  type        = string
}

variable "ssh_user" {
  description = "Login user of the image."
  type        = string
  default     = "cc"
}

variable "admin_cidr" {
  description = "Address range allowed to use SSH, such as 203.0.113.7/32."
  type        = string

  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && !endswith(var.admin_cidr, "/0")
    error_message = "admin_cidr must be a valid CIDR and must not be open to everyone."
  }
}
