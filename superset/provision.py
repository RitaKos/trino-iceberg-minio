import json
import os
from pathlib import Path

from flask import g
from superset import db, security_manager
from superset.app import create_app


SLUG = "sales-report"
METRIC = "sales_total"
DATASET = "sales_by_day"
WEEK = "1998-03-02 : 1998-03-09"
MONTHS = "1997-08-01 : 1998-08-01"
CHARTS = (
    ("Сравнение стран по дням", "Сумма заказов по регионам и дням",
     "echarts_timeseries_bar", ("country_name",), "P1D", WEEK),
    ("Сумма заказов по дням", "Сумма заказов по дням",
     "echarts_timeseries_bar", (), "P1D", WEEK),
    ("Сумма заказов по сегментам и дням", "Сумма заказов по сегментам и дням",
     "echarts_timeseries_line", ("market_segment_cd",), "P1D", WEEK),
    ("Сумма заказов по месяцам", "Сумма заказов по странам, сегментам и дням",
     "echarts_timeseries_bar", (), "P1M", MONTHS),
)


def build_chart(dataset, admin, title, previous_title, kind, dimensions, grain, period):
    from superset.models.slice import Slice

    existing = db.session.query(Slice).filter_by(datasource_id=dataset.id)
    chart = existing.filter_by(slice_name=title).one_or_none()
    if chart is None and title != previous_title:
        chart = existing.filter_by(slice_name=previous_title).one_or_none()
    if chart is None:
        chart = Slice(datasource_id=dataset.id, datasource_type="table")
        db.session.add(chart)
    chart.slice_name = title
    chart.datasource_name = dataset.table_name
    chart.viz_type = kind
    chart.owners = [admin]
    form = {
        "datasource": f"{dataset.id}__table",
        "viz_type": kind,
        "metrics": [METRIC],
        "groupby": list(dimensions),
        "adhoc_filters": [],
        "x_axis": "order_dt",
        "granularity_sqla": "order_dt",
        "time_grain_sqla": grain,
        "time_range": period,
        "row_limit": 100000,
        "show_legend": bool(dimensions),
        "legend_type": "scroll",
        "marker_enabled": kind == "echarts_timeseries_line",
        "marker_size": 5,
        "x_axis_time_format": "%m.%Y" if grain == "P1M" else "%d.%m",
        "tooltip_time_format": "%m.%Y" if grain == "P1M" else "%d.%m.%Y",
        "x_axis_sort_asc": True,
        "y_axis_format": "~s",
    }
    chart.params = json.dumps(form, ensure_ascii=False)
    return chart


def dashboard_layout(charts):
    positions = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
        "GRID_ID": {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]},
    }
    chart_rows = ((charts[0],), (charts[1], charts[2]), (charts[3],))
    for index, row in enumerate(chart_rows, start=1):
        row_id = f"ROW-{index}"
        parents = ["ROOT_ID", "GRID_ID"]
        positions["GRID_ID"]["children"].append(row_id)
        positions[row_id] = {"id": row_id, "type": "ROW", "parents": parents, "children": [], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for chart in row:
            chart_id = f"CHART-{chart.id}"
            positions[row_id]["children"].append(chart_id)
            positions[chart_id] = {
                "id": chart_id, "type": "CHART", "parents": [*parents, row_id], "children": [],
                "meta": {"chartId": chart.id, "uuid": str(chart.uuid), "sliceName": chart.slice_name,
                         "width": 12 // len(row), "height": 36 if index == 1 else 30},
            }
    return positions


def filters(dataset, charts):
    fields = (
        ("days", "Период для дневных графиков", None, WEEK, charts[:3]),
        ("months", "Период для месячного графика", None, MONTHS, charts[3:]),
        ("countries", "Страны", "country_name", None, charts),
        ("segments", "Сегменты клиентов", "market_segment_cd", None, charts),
        ("regions", "Регионы", "region_name", None, charts),
    )
    result = []
    for key, label, column, default, scoped_charts in fields:
        targets = [{"datasetId": dataset.id, "column": {"name": column}}] if column else [{}]
        extra_form_data = {}
        if default:
            if column:
                extra_form_data["filters"] = [{"col": column, "op": "IN", "val": default}]
            else:
                extra_form_data["time_range"] = default
        scope_ids = [chart.id for chart in scoped_charts]
        result.append({
            "id": f"NATIVE_FILTER-{key}", "name": label,
            "filterType": "filter_select" if column else "filter_time",
            "type": "NATIVE_FILTER", "targets": targets,
            "defaultDataMask": {"extraFormData": extra_form_data,
                                "filterState": {"value": default} if default else {}, "ownState": {}},
            "controlValues": {"multiSelect": True} if column else {},
            "cascadeParentIds": [],
            "scope": {"rootPath": ["ROOT_ID"], "excluded": [chart.id for chart in charts if chart.id not in scope_ids]},
            "chartsInScope": scope_ids, "tabsInScope": [],
        })
    return result


def provision():
    app = create_app()
    with app.test_request_context():
        from superset.connectors.sqla.models import SqlaTable, SqlMetric, TableColumn
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard

        admin = security_manager.find_user(username="admin")
        if admin is None:
            raise RuntimeError("The local Superset admin has not been initialized.")
        g.user = admin
        database = db.session.query(Database).filter_by(database_name="Lakehouse Trino").one_or_none()
        if database is None:
            database = Database(database_name="Lakehouse Trino")
            db.session.add(database)
        database.set_sqlalchemy_uri(os.environ["TRINO_SQLALCHEMY_URI"])
        db.session.flush()
        dataset = db.session.query(SqlaTable).filter_by(database_id=database.id, table_name=DATASET).one_or_none()
        if dataset is None:
            dataset = SqlaTable(table_name=DATASET, schema="data_mart", database=database)
            db.session.add(dataset)
        dataset.sql = Path(__file__).with_name("sales.sql").read_text(encoding="utf-8").strip()
        dataset.main_dttm_col = "order_dt"
        dataset.owners = [admin]
        db.session.flush()
        fields = (
            ("order_dt", "DATE"),
            ("market_segment_cd", "VARCHAR"),
            ("region_name", "VARCHAR"),
            ("country_name", "VARCHAR"),
            ("order_total_amt", "DECIMAL(38, 2)"),
        )
        columns = {col.column_name: col for col in dataset.columns}
        for column_name, kind in fields:
            if column_name not in columns:
                dataset.columns.append(TableColumn(column_name=column_name, type=kind,
                                                   is_dttm=kind == "DATE", groupby=True, filterable=True))
        if not any(metric.metric_name == METRIC for metric in dataset.metrics):
            dataset.metrics.append(SqlMetric(metric_name=METRIC, verbose_name="Сумма заказов",
                                             expression="SUM(order_total_amt)", d3format=",.2f"))
        charts = [build_chart(dataset, admin, *spec) for spec in CHARTS]
        db.session.flush()
        dashboard = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
        if dashboard is None:
            dashboard = Dashboard(slug=SLUG)
            db.session.add(dashboard)
        dashboard.dashboard_title = "Sales Report"
        dashboard.description = "Сумма заказов по дате, сегменту клиента и географии"
        dashboard.published = True
        dashboard.owners = [admin]
        dashboard.slices = charts
        dashboard.position_json = json.dumps(dashboard_layout(charts), ensure_ascii=False)
        dashboard.json_metadata = json.dumps({"native_filter_configuration": filters(dataset, charts)}, ensure_ascii=False)
        db.session.commit()
        print(f"Dashboard created at {dashboard.url}", flush=True)


if __name__ == "__main__":
    provision()
