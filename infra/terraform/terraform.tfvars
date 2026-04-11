# Fill these in before running `terraform plan`.
#
# key_pair_name_tokyo / key_pair_name_frankfurt:
#   AWS key pairs are region-scoped. Each name must exist in its own region.
#
# allowed_ssh_cidrs:
#   Your public IP in CIDR form. Find it with `curl ifconfig.me`.
#   Use ["1.2.3.4/32"] to restrict SSH to just your IP.

key_pair_name_tokyo     = "tokyo_key"
key_pair_name_frankfurt = "frankfurt_key"
allowed_ssh_cidrs       = ["0.0.0.0/0"]
