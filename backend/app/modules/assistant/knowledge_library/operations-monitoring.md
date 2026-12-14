# Tasks, monitoring, and performance operations

Keywords: autopilot, query autopilot, tasks, task graph, scheduling, orchestration, monitoring, query history, active query, active queries, query cost, explain, cluster, table health, optimize, compaction, data loads, production health, audit trail.

Tasks (Data Management → Tasks) schedule and orchestrate SQL work. A Task Graph links task nodes and records graph and node attempts; the page shows task state and run history. Astro can explain the flow or draft supported task SQL, but a question about a particular run needs authorized runtime evidence.

Monitoring (Operations → Monitoring) groups AI Monitoring, Queries, Audit Trail, Data Loads, Cluster Monitor and Production Health. Queries has the tabs Running now (current work), History (what ran), Cost and Autopilot. Query Autopilot watches recurring queries, notices when they slow down or could run faster, tests a possible improvement safely and suggests it; nothing changes until an authorized person approves. Nothing needs to be turned on to read its findings. EXPLAIN describes a query's plan without running it; History and Cost show what past queries actually did. Cluster Monitor reports whether the query engine, session store, scheduler and workers are up, plus query health counters. `SHOW TABLE HEALTH` reports small files and old versions, and `ALTER TABLE ... OPTIMIZE` merges small files without changing rows; it is maintenance rather than a data transformation.

LakeSpace has no resource groups or workload classifiers. Monitoring and capacity decisions require live measurements rather than assumptions from reference docs. Audit Trail tracks LakeSpace actions; it does not replace engine authorization.

