# PA3


Steps to get started:

Create a new python env

python3 -m venv venv

Then go to your activate file at venv/bin/activate and add this line:

export OS_CLIENT_CONFIG_FILE=.config/openstack/clouds.yaml

then run

source venv/bin/activate


And now that your python env is activated run the playbook: 

ansible-playbook -i inventory.ini -e "@variables.yaml" master_playbook.yaml# iot-image-inference-pipeline
