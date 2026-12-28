locals {
  workers = [for i in range(var.worker_count) : "${var.name_prefix}-worker-${i + 1}"]
}

data "openstack_networking_network_v2" "tenant" {
  name = var.network_name
}

resource "openstack_compute_keypair_v2" "nodes" {
  name       = var.name_prefix
  public_key = file(pathexpand(var.ssh_public_key_path))
}

resource "openstack_networking_secgroup_v2" "nodes" {
  name        = var.name_prefix
  description = "SSH from the administrator, anything between cluster nodes"
}

resource "openstack_networking_secgroup_rule_v2" "ssh" {
  security_group_id = openstack_networking_secgroup_v2.nodes.id
  direction         = "ingress"
  ethertype         = "IPv4"
  protocol          = "tcp"
  port_range_min    = 22
  port_range_max    = 22
  remote_ip_prefix  = var.admin_cidr
}

# Kafka, MongoDB and the Kubernetes API are only reachable inside the cluster.
resource "openstack_networking_secgroup_rule_v2" "internal" {
  security_group_id = openstack_networking_secgroup_v2.nodes.id
  direction         = "ingress"
  ethertype         = "IPv4"
  remote_group_id   = openstack_networking_secgroup_v2.nodes.id
}

resource "openstack_networking_port_v2" "server" {
  name               = "${var.name_prefix}-server"
  network_id         = data.openstack_networking_network_v2.tenant.id
  security_group_ids = [openstack_networking_secgroup_v2.nodes.id]
}

resource "openstack_compute_instance_v2" "server" {
  name        = "${var.name_prefix}-server"
  image_name  = var.image_name
  flavor_name = var.flavor_name
  key_pair    = openstack_compute_keypair_v2.nodes.name

  network {
    port = openstack_networking_port_v2.server.id
  }
}

resource "openstack_networking_port_v2" "worker" {
  for_each           = toset(local.workers)
  name               = each.key
  network_id         = data.openstack_networking_network_v2.tenant.id
  security_group_ids = [openstack_networking_secgroup_v2.nodes.id]
}

resource "openstack_compute_instance_v2" "worker" {
  for_each    = toset(local.workers)
  name        = each.key
  image_name  = var.image_name
  flavor_name = var.flavor_name
  key_pair    = openstack_compute_keypair_v2.nodes.name

  network {
    port = openstack_networking_port_v2.worker[each.key].id
  }
}

# Only the server is public. It is also the SSH jump host for the workers.
resource "openstack_networking_floatingip_v2" "server" {
  pool = var.external_network_name
}

resource "openstack_networking_floatingip_associate_v2" "server" {
  floating_ip = openstack_networking_floatingip_v2.server.address
  port_id     = openstack_networking_port_v2.server.id
}

resource "local_file" "inventory" {
  filename        = "${path.module}/../ansible/inventory.ini"
  file_permission = "0600"
  content = templatefile("${path.module}/inventory.tftpl", {
    server_name = openstack_compute_instance_v2.server.name
    public_ip   = openstack_networking_floatingip_v2.server.address
    private_ip  = openstack_networking_port_v2.server.all_fixed_ips[0]
    workers     = { for name, port in openstack_networking_port_v2.worker : name => port.all_fixed_ips[0] }
    ssh_user    = var.ssh_user
    ssh_key     = var.ssh_private_key_path
  })
}
