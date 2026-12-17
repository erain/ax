# AX live task log demos

Both demos were recorded with VHS on a disposable Kind v1.37 cluster with
Substrate v1.1.0 release images, four gVisor workers, PostgreSQL, and AX built
from the commits below. The E2E configuration enables task logs and applies
the optional namespaced Role. Only synthetic output was used; no credentials
were printed. The recordings are not edited.

## `demo.gif`: `AX/StreamTaskLogs`

Recorded from three asserted E2E tests at AX commit
`00bbd30` (google/ax#615). After `make e2e-setup`, repeat it with:

```sh
./hack/run-e2e.sh -test.run '^TestE2E_TaskLogs(|OtherActor|RecreatedTask)$'
```

- `TestE2E_TaskLogs` requests logs for a suspended task, gets
  `FailedPrecondition`, and checks that the actor is still suspended. It
  resumes the task and receives its lines, with the host's timestamp and the
  container name. It suspends the task and checks that the stream ends
  without an error. It then opens a new stream after a resume.
- `TestE2E_TaskLogsOtherActor` follows a task while another actor on the same
  worker writes 2 MiB lines. The stream stays open and shows only its own
  task's lines.
- `TestE2E_TaskLogsRecreatedTask` deletes a task and creates it again while a
  stream follows it. The stream ends with `Aborted`.

## `cli.gif`: `ax logs -f`

Recorded with the `ax` built from the follow-up to google/ax#615, commit
`9ff0929`, against the same cluster. The commands are the ones shown. `demo`
is a task whose command prints one line each second.
