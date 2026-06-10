package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"github.com/docker/docker/api/types"
	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/mount"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
)


func RunSandboxedSubmission(submissionID string, binaryPath string) error {
	ctx := context.Background()
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return fmt.Errorf("failed to connect to docker daemon: %w", err)
	}
	defer cli.Close()

	imageName := "alpine:latest"
	_, err = cli.ImagePull(ctx, imageName, types.ImagePullOptions{})
	if err != nil {
		return fmt.Errorf("failed to pull base image: %w", err)
	}

	absoluteBinaryPath, _ := filepath.Abs(binaryPath)
	executableName := filepath.Base(absoluteBinaryPath)

	containerConfig := &container.Config{
		Image:           imageName,
		NetworkDisabled: true, 
		Cmd:             []string{"/" + executableName},
	}

	hostConfig := &container.HostConfig{
		Mounts: []mount.Mount{
			{
				Type:     mount.TypeBind,
				Source:   absoluteBinaryPath,
				Target:   "/" + executableName,
				ReadOnly: true,
			},
		},
		Resources: container.Resources{
			Memory: 256 * 1024 * 1024,
			MemorySwap: 256 * 1024 * 1024,
			NanoCPUs: 1 * 1000000000, 
		},
		CapDrop: []string{"ALL"},
	}

	containerName := fmt.Sprintf("sandbox_%s", submissionID)
	resp, err := cli.ContainerCreate(ctx, containerConfig, hostConfig, nil, nil, containerName)
	if err != nil {
		return fmt.Errorf("failed to create sandbox container: %w", err)
	}

	defer func() {
		removeOptions := types.ContainerRemoveOptions{Force: true}
		if err := cli.ContainerRemove(ctx, resp.ID, removeOptions); err != nil {
			log.Printf("Warning: Failed to cleanup container %s: %v", resp.ID, err)
		}
	}()

	// Start
	log.Printf("Starting sandbox execution for %s...", submissionID)
	if err := cli.ContainerStart(ctx, resp.ID, types.ContainerStartOptions{}); err != nil {
		return fmt.Errorf("failed to start sandbox: %w", err)
	}

	// Wait
	statusCh, errCh := cli.ContainerWait(ctx, resp.ID, container.WaitConditionNotRunning)
	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("container error during execution: %w", err)
		}
	case status := <-statusCh:
		log.Printf("Sandbox %s exited with status code: %d", submissionID, status.StatusCode)
		if status.StatusCode == 137 {
			log.Println("Note: Status 137 indicates the process was killed (likely an OOM exception).")
		}
	}

	// Retrieve
	out, err := cli.ContainerLogs(ctx, resp.ID, types.ContainerLogsOptions{ShowStdout: true, ShowStderr: true})
	if err != nil {
		return fmt.Errorf("failed to retrieve logs: %w", err)
	}
	defer out.Close()

	stdcopy.StdCopy(os.Stdout, os.Stderr, out)
	return nil
}

func main() {
	mockBinary := "/tmp/contestant_engine"
	os.WriteFile(mockBinary, []byte("#!/bin/sh\necho 'Mock trading engine running...'\n"), 0755)

	err := RunSandboxedSubmission("team_a_123", mockBinary)
	if err != nil {
		log.Fatalf("Sandbox failure: %v", err)
	}
}