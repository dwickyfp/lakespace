# Where things are in LakeSpace

Keywords: where, menu, find, open, navigate, sidebar, which page, where can I see, where do I, go to, di mana, menu mana, halaman, buka.

Use these exact menu names when telling someone where to go. The sidebar starts with **Home** and **Studio**, then these groups and pages:

- **Home**: the start page.
- **Studio**: LakeStudio, where people chat with agents, build artifacts and open **Dataviz** dashboards. The **Home** and **Studio** switch at the top of the sidebar goes back and forth.
- **Develop → Workspaces**: the SQL editor, where people write and run queries in worksheets and notebooks.
- **Develop → Database Explorer**: browse databases, tables, views and stages; upload files to a stage. **Stages** and **Functions** open from here and belong to the same group.
- **Develop → Tasks**: scheduled SQL work, task graphs and their run history.
- **Develop → Connections**: the outside databases LakeSpace can read, such as PostgreSQL or Snowflake.
- **AI & ML → Agents**: Studio agents and their settings. **Skills**, **Tools** and **AI Search** sit under the same group.
- **AI & ML → Semantic Views**: governed business definitions (metrics, breakdowns, verified questions); draft, review and publish them here.
- **AI & ML → Business Ontology**: shared business terms, their synonyms and the metrics they map to; stewards review proposed changes.
- **AI & ML → Entities**, **Feature Store** and **ML Models**.
- **Admin → Users**: people who can sign in.
- **Admin → Roles**: roles and who has them.
- **Admin → Data Access**: tabs **Roles**, **Data access**, **Policies** and **Check access**. On **Data access** you can let a role use a table, show a person only some rows, or hide a sensitive column. **Check access** shows what one person gets on one table with a chosen role.
- **Admin → Audit**: who did what.
- **Monitor**: **Queries**, **Data Loads**, **AI Monitoring**, **Cluster Monitor** and **Production Health**.
- **Admin → AI Providers**: the AI services and models LakeSpace uses. **Admin Settings** holds system settings, and **Migration** moves data in from another system.
- **Docs**, at the bottom of the sidebar, opens the user guide in a new tab.

On a tablet the sidebar becomes a rail with **Home**, **Workspaces**, **Explorer**, **AI & ML**, **Monitor** and **Admin**; each rail item opens its pages.

**Monitor → Queries** has four tabs:
- **Running now**: queries that are running at this moment.
- **History**: queries that already ran, with status, time and errors.
- **Cost**: which queries and users use the most resources.
- **Autopilot**: Query Autopilot watches recurring queries, notices when they slow down or could be faster, tests a possible improvement safely, and suggests it. A suggestion is only a proposal: nothing changes until an authorized person reviews and approves it. Nothing needs to be turned on to read its findings.

The role picker at the bottom left of the sidebar sets the one active role; what you can see and do on every page follows that role.
