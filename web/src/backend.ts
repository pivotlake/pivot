// Talking to the web backend (`web/server`), which reads the pivot server
// for the page.

// Why the backend could not do what `response` answers. The backend answers
// what it could not do with the reason, as JSON. Anything else means the
// backend itself did not answer.
export async function readFailure(response: Response): Promise<Error> {
  if (response.headers.get("content-type")?.includes("application/json")) {
    const failure: { error: string } = await response.json();
    return new Error(failure.error);
  }
  return new Error(
    `the web backend is not answering (HTTP ${response.status}); start it with \`cargo run\` in web/server`,
  );
}

// What the backend answered, or an error saying why it could not.
async function readAnswer<Answer>(response: Response): Promise<Answer> {
  if (response.ok) {
    return response.json();
  }
  throw await readFailure(response);
}

// Asks the backend for one of its readings of the pivot server.
export async function readBackend<Reading>(path: string): Promise<Reading> {
  return readAnswer(await fetch(path));
}

// Hands the backend `request` to act on, and returns what came of it.
export async function postBackend<Answer>(path: string, request: unknown): Promise<Answer> {
  return readAnswer(
    await fetch(path, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(request),
    }),
  );
}
