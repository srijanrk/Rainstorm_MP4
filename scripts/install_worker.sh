#!/bin/bash

# Install worker binary to workers vm2-vm10

echo "Installing worker binary to workers vm2-vm10..."

for i in {2..10}; do
    vm="vm$i"
    echo "Installing worker binary to $vm..."

    # Copy worker binary to worker
    echo "Copying worker binary to $vm..."
    scp ./bin/worker "$vm":~/ || { echo "Failed to copy worker binary to $vm"; continue; }

    # Move worker binary to /usr/local/bin/rainstorm-worker
    echo "Moving worker binary to /usr/local/bin/rainstorm-worker on $vm..."
    ssh "$vm" "sudo mv ~/worker /usr/local/bin/rainstorm-worker" || { echo "Failed to move worker binary on $vm"; continue; }

    echo "Worker binary installed successfully to $vm!"
done

echo "Worker installation completed for all workers!"
