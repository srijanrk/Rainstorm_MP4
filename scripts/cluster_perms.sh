#!/bin/bash

TARGET_DIRS="/opt/hadoop_data /opt/spark /opt/hadoop/logs"

echo "Starting permission fix for user: $USER on group: cs425"
echo "Targeting VMs: vm1 through vm10"

for i in {1..10}
do
    HOST="vm$i"

    ssh -t $HOST "
        echo ' Trying on $HOST.'
        sudo chown -R skunta2:cs425 $TARGET_DIRS
        echo ' Done on $HOST.'

    "
done