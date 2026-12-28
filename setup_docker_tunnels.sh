#!/bin/bash
# this is not working but the ssh commands are in here
# Enable debugging
set -x

# Function to open a new terminal tab with a specified command
open_in_new_terminal() {
    cmd.exe /C "start wt -w 0 nt --title 'SSH Tunnel - $1' bash -c '$1; exec bash'"
}

# Set up tunnels in separate terminals
open_in_new_terminal "ssh -i .config/privateKey/team1Key.pem -o ProxyCommand='ssh -i .config/privateKey/F24_BASTION.pem cc@129.114.27.250 -W %h:%p' -L 2375:localhost:2375 cc@192.168.5.29"
open_in_new_terminal "ssh -i .config/privateKey/team1Key.pem -o ProxyCommand='ssh -i .config/privateKey/F24_BASTION.pem cc@129.114.27.250 -W %h:%p' -L 2376:localhost:2375 cc@192.168.5.123"
open_in_new_terminal "ssh -i .config/privateKey/team1Key.pem -o ProxyCommand='ssh -i .config/privateKey/F24_BASTION.pem cc@129.114.27.250 -W %h:%p' -L 2377:localhost:2375 cc@192.168.5.3"
open_in_new_terminal "ssh -i .config/privateKey/team1Key.pem -o ProxyCommand='ssh -i .config/privateKey/F24_BASTION.pem cc@129.114.27.250 -W %h:%p' -L 2378:localhost:2375 cc@192.168.5.135"

# Disable debugging
set +x

echo "All tunnels established in separate terminal tabs. You can now connect to Docker."
