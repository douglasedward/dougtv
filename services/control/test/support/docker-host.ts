import { existsSync } from 'node:fs';
import { homedir } from 'node:os';

/**
 * Points testcontainers at the Docker socket when it cannot find one.
 *
 * testcontainers reads DOCKER_HOST and a fixed list of socket paths. It
 * does NOT read the Docker CLI's active context, so on a machine where
 * Docker comes from Colima the CLI works perfectly while testcontainers
 * reports "Could not find a working container runtime strategy" — a
 * confusing failure that looks like a broken test rather than a missing
 * environment variable.
 *
 * On Linux and in CI, /var/run/docker.sock exists and this is a no-op.
 */
export default function resolveDockerHost(): void {
  if (process.env.DOCKER_HOST !== undefined) return;
  if (existsSync('/var/run/docker.sock')) return;

  const colimaSocket = `${homedir()}/.colima/default/docker.sock`;
  if (!existsSync(colimaSocket)) return;

  process.env.DOCKER_HOST = `unix://${colimaSocket}`;
  // Ryuk (the reaper container) bind-mounts the socket from inside the
  // VM, where it sits at the standard path whatever the host sees.
  process.env.TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE ??= '/var/run/docker.sock';
}
