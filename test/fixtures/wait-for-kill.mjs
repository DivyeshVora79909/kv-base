// A pending promise alone lets Node exit with code 13. Listening for
// disconnect keeps the IPC channel alive until the parent kills the child.
export function waitForKill(message) {
  process.once('disconnect', () => process.exit(1));
  process.send(message);
  return new Promise(() => {});
}
