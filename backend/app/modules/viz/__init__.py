"""LakeSpace's visualization core: worksheets, calculations, dashboards.

The core keeps three layers apart:

* :mod:`app.modules.viz.spec` — worksheet/dashboard specifications. A
  worksheet is column/row shelves of field pills, a marks card, filters,
  sort, top-N and calculated fields; a dashboard is a zone layout.
* :mod:`app.modules.viz.compiler` — the client of the engine's worksheet
  compiler (``lakespace_sql::calc``): the calculation language and the one
  layered query (context filters, fixed LODs, dimension filters, view
  aggregation, measure filters, table calculations) live in the engine.
* :mod:`app.modules.viz.showme` — chart-type requirements and ranking, plus
  the field-placement engine that turns a chart intent into a worksheet.
* :mod:`app.modules.viz.presmodel` — the presentation model: field
  classification, aggregation, table calculations and formatting, served to
  the renderer.
* :mod:`app.modules.viz.service` — execution under the caller's engine
  session, artifact persistence and dashboard composition.

Queries run on the LakeSpace engine; the agent loop and the SQL guard are
reused unchanged.
"""
