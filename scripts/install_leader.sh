#!/bin/bash

# Install leader and rainstorm binaries to vm1

echo "Installing leader and rainstorm binaries to vm1..."

# Copy leader binary to vm1
echo "Copying leader binary..."
scp ./bin/leader vm1:~/ || { echo "Failed to copy leader binary"; exit 1; }

# Move leader binary to /usr/local/bin/rainstorm-leader on vm1
echo "Moving leader binary to /usr/local/bin/rainstorm-leader..."
ssh vm1 "sudo mv ~/leader /usr/local/bin/rainstorm-leader" || { echo "Failed to move leader binary"; exit 1; }

# Copy rainstorm binary to vm1
echo "Copying rainstorm binary..."
scp ./bin/rainstorm vm1:~/ || { echo "Failed to copy rainstorm binary"; exit 1; }

# Move rainstorm binary to /usr/local/bin/rainstorm on vm1
echo "Moving rainstorm binary to /usr/local/bin/rainstorm..."
ssh vm1 "sudo mv ~/rainstorm /usr/local/bin/rainstorm" || { echo "Failed to move rainstorm binary"; exit 1; }

echo "Leader and rainstorm binaries installed successfully to vm1!"
