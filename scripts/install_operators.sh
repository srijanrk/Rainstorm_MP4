#!/bin/bash

# Install operators to workers vm2-vm10

echo "Installing operators to workers vm2-vm10..."

for i in {2..10}; do
    vm="vm$i"
    echo "Installing operators to $vm..."

    # Copy operators directory to worker's home directory first
    echo "Copying operators to $vm home directory..."
    scp -r ./bin/operators "$vm":~/ || { echo "Failed to copy operators to $vm"; continue; }

    # Remove existing operators directory if it exists
    echo "Removing existing operators directory on $vm..."
    ssh "$vm" "sudo rm -rf /opt/rainstorm/operators" || { echo "Failed to remove existing operators directory on $vm"; continue; }

    # Create operators directory on worker and move files
    echo "Creating /opt/rainstorm/operators directory on $vm..."
    ssh "$vm" "sudo mkdir -p /opt/rainstorm/operators" || { echo "Failed to create operators directory on $vm"; continue; }

    # Move operators directory to final location
    echo "Moving operators to /opt/rainstorm/operators on $vm..."
    ssh "$vm" "sudo mv ~/operators /opt/rainstorm/" || { echo "Failed to move operators on $vm"; continue; }

    echo "Operators installed successfully to $vm!"
done

echo "Operators installation completed for all workers!"
