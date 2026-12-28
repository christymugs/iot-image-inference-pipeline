output "server_public_ip" {
  description = "Address of the Kubernetes server and SSH jump host."
  value       = openstack_networking_floatingip_v2.server.address
}
