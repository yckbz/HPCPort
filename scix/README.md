# HPCPort for SciX

The HPCPort sidebar entry returns to the current local project conversation. When no project conversation is open, it offers configured projects with an attached compute server. Tools named `hpcport_*` use the selected conversation's working directory. Submission, remote command, transfer and wait cards stay in the conversation and show status, approval review and available logs. The separate HPCPort management entry contains the full approvals, jobs, audit and configuration workbench.

When management is opened from a conversation, the leading Back button returns to that same conversation. The management project filter is independent of the return destination. Settings offers a direct conversation action for a project with a local directory and an attached server.

The desktop plugin uses SciX's managed Python and its own local HPCPort service. Existing projects, server configurations and SQLite history can be copied at first setup, or you can start with an empty workbench. An import requires the source workbench to have no active jobs, operations, approvals or waits. The copy uses SQLite's online backup API and does not take over the source daemon. SSH uses the operating system's configured SSH client.

Slurm batches, background SSH operations, transfers and waits update their original cards. Tracking continues while SciX is closed. When an outcome still needs attention, a SciX Host notification resumes the authorized originating conversation, including after a restart. Results already received in the conversation are recorded and skipped. The Agent follows the original user's instructions when deciding how to proceed.

A remote command or transfer returns its result in the call when it finishes within 20 seconds. Work still running then continues in the background and wakes its conversation when it ends. When all of a project's background slots are busy, a remote command runs as an ordinary foreground call instead.

Individual background jobs can wake their conversation automatically. A `wait_for` call takes over notifications for its selected batches and operations in that conversation. Member cards keep updating, including work that ends after the wait resolves. The group wakes the conversation once when its condition is met or its deadline passes. An explicitly set failure threshold can also resolve the wait early.

Build an offline ZIP (with preinstalled Python wheels) for SciX's local plugin installer with `python3 scix/build.py --python /path/to/scix/python3`, or a pure-source npm-compatible `.tgz` package (for `bohr plugins upload`, with `requirements.lock` installed on first use) with `--format tgz` or a `.tgz`/`.tar.gz` `--output` path. The bundle targets macOS; offline ZIPs must be built on the target architecture for the managed Python ABI.
