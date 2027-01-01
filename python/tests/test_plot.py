# SPDX-License-Identifier: Apache-2.0
# Adapted from Apache Spark v4.2.1, python/pyspark/sql/tests/plot/test_frame_plot_plotly.py and
# test_frame_plot.py (Apache License 2.0; see NOTICE): both in one class, changed in their imports;
# `DataFramePlotEdgeTests` is Krishiv's own.
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

from datetime import datetime

import pytest

from krishiv.errors import PySparkTypeError, PySparkValueError
from krishiv.sql import Row
from pyspark_udf._support import ReusedSQLTestCase

pytest.importorskip("plotly")
pytest.importorskip("pandas")

from krishiv.sql.plot import PySparkSampledPlotBase, PySparkTopNPlotBase
from krishiv.sql.plot.core import PySparkHistogramPlotBase, PySparkPlotAccessor


class DataFramePlotTests(ReusedSQLTestCase):
    @property
    def sdf(self):
        data = [("A", 10, 1.5), ("B", 30, 2.5), ("C", 20, 3.5)]
        columns = ["category", "int_val", "float_val"]
        return self.spark.createDataFrame(data, columns)

    @property
    def sdf2(self):
        data = [(5.1, 3.5, "0"), (4.9, 3.0, "0"), (7.0, 3.2, "1"), (6.4, 3.2, "1"), (5.9, 3.0, "2")]
        columns = ["length", "width", "species"]
        return self.spark.createDataFrame(data, columns)

    @property
    def sdf3(self):
        data = [
            (3, 5, 20, datetime(2018, 1, 31)),
            (2, 5, 42, datetime(2018, 2, 28)),
            (3, 6, 28, datetime(2018, 3, 31)),
            (9, 12, 62, datetime(2018, 4, 30)),
        ]
        columns = ["sales", "signups", "visits", "date"]
        return self.spark.createDataFrame(data, columns)

    @property
    def sdf4(self):
        data = [
            ("A", 50, 55),
            ("B", 55, 60),
            ("C", 60, 65),
            ("D", 65, 70),
            ("E", 70, 75),
            # outliers
            ("F", 10, 15),
            ("G", 85, 90),
            ("H", 5, 150),
        ]
        columns = ["student", "math_score", "english_score"]
        return self.spark.createDataFrame(data, columns)

    def _check_fig_data(self, fig_data, **kwargs):
        for key, expected_value in kwargs.items():
            if key in ["x", "y", "labels", "values"]:
                converted_values = [v.item() if hasattr(v, "item") else v for v in fig_data[key]]
                self.assertEqual(converted_values, expected_value)
            else:
                self.assertEqual(fig_data[key], expected_value)

    def test_line_plot(self):
        # single column as vertical axis
        fig = self.sdf.plot(kind="line", x="category", y="int_val")
        expected_fig_data = {
            "mode": "lines",
            "name": "",
            "orientation": "v",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [10, 30, 20],
            "yaxis": "y",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)

        # multiple columns as vertical axis
        fig = self.sdf.plot.line(x="category", y=["int_val", "float_val"])
        expected_fig_data = {
            "mode": "lines",
            "name": "int_val",
            "orientation": "v",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [10, 30, 20],
            "yaxis": "y",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)
        expected_fig_data = {
            "mode": "lines",
            "name": "float_val",
            "orientation": "v",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [1.5, 2.5, 3.5],
            "yaxis": "y",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data)

    def test_bar_plot(self):
        # single column as vertical axis
        fig = self.sdf.plot(kind="bar", x="category", y="int_val")
        expected_fig_data = {
            "name": "",
            "orientation": "v",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [10, 30, 20],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)

        # multiple columns as vertical axis
        fig = self.sdf.plot.bar(x="category", y=["int_val", "float_val"])
        expected_fig_data = {
            "name": "int_val",
            "orientation": "v",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [10, 30, 20],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)
        expected_fig_data = {
            "name": "float_val",
            "orientation": "v",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [1.5, 2.5, 3.5],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data)

    def test_barh_plot(self):
        # single column as vertical axis
        fig = self.sdf.plot(kind="barh", x="category", y="int_val")
        expected_fig_data = {
            "name": "",
            "orientation": "h",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [10, 30, 20],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)

        # multiple columns as vertical axis
        fig = self.sdf.plot.barh(x="category", y=["int_val", "float_val"])
        expected_fig_data = {
            "name": "int_val",
            "orientation": "h",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [10, 30, 20],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)
        expected_fig_data = {
            "name": "float_val",
            "orientation": "h",
            "x": ["A", "B", "C"],
            "xaxis": "x",
            "y": [1.5, 2.5, 3.5],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data)

        # multiple columns as horizontal axis
        fig = self.sdf.plot.barh(x=["int_val", "float_val"], y="category")
        expected_fig_data = {
            "name": "int_val",
            "orientation": "h",
            "y": ["A", "B", "C"],
            "xaxis": "x",
            "x": [10, 30, 20],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)
        expected_fig_data = {
            "name": "float_val",
            "orientation": "h",
            "y": ["A", "B", "C"],
            "xaxis": "x",
            "x": [1.5, 2.5, 3.5],
            "yaxis": "y",
            "type": "bar",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data)

    def test_scatter_plot(self):
        fig = self.sdf2.plot(kind="scatter", x="length", y="width")
        expected_fig_data = {
            "name": "",
            "orientation": "v",
            "x": [5.1, 4.9, 7.0, 6.4, 5.9],
            "xaxis": "x",
            "y": [3.5, 3.0, 3.2, 3.2, 3.0],
            "yaxis": "y",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)
        expected_fig_data = {
            "name": "",
            "orientation": "v",
            "y": [5.1, 4.9, 7.0, 6.4, 5.9],
            "xaxis": "x",
            "x": [3.5, 3.0, 3.2, 3.2, 3.0],
            "yaxis": "y",
            "type": "scatter",
        }
        fig = self.sdf2.plot.scatter(x="width", y="length")
        self._check_fig_data(fig["data"][0], **expected_fig_data)

    def test_area_plot(self):
        # single column as vertical axis
        fig = self.sdf3.plot(kind="area", x="date", y="sales")
        expected_x = [
            datetime(2018, 1, 31, 0, 0),
            datetime(2018, 2, 28, 0, 0),
            datetime(2018, 3, 31, 0, 0),
            datetime(2018, 4, 30, 0, 0),
        ]
        expected_fig_data = {
            "name": "",
            "orientation": "v",
            "x": expected_x,
            "xaxis": "x",
            "y": [3, 2, 3, 9],
            "yaxis": "y",
            "mode": "lines",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)

        # multiple columns as vertical axis
        fig = self.sdf3.plot.area(x="date", y=["sales", "signups", "visits"])
        expected_fig_data = {
            "name": "sales",
            "orientation": "v",
            "x": expected_x,
            "xaxis": "x",
            "y": [3, 2, 3, 9],
            "yaxis": "y",
            "mode": "lines",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)
        expected_fig_data = {
            "name": "signups",
            "orientation": "v",
            "x": expected_x,
            "xaxis": "x",
            "y": [5, 5, 6, 12],
            "yaxis": "y",
            "mode": "lines",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data)
        expected_fig_data = {
            "name": "visits",
            "orientation": "v",
            "x": expected_x,
            "xaxis": "x",
            "y": [20, 42, 28, 62],
            "yaxis": "y",
            "mode": "lines",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][2], **expected_fig_data)

    def test_pie_plot(self):
        # single column as 'y'
        fig = self.sdf3.plot(kind="pie", x="date", y="sales")
        expected_x = [
            datetime(2018, 1, 31, 0, 0),
            datetime(2018, 2, 28, 0, 0),
            datetime(2018, 3, 31, 0, 0),
            datetime(2018, 4, 30, 0, 0),
        ]
        expected_fig_data_sales = {
            "name": "",
            "labels": expected_x,
            "values": [3, 2, 3, 9],
            "type": "pie",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data_sales)

        # all numeric columns as 'y'
        expected_fig_data_signups = {
            "name": "",
            "labels": expected_x,
            "values": [5, 5, 6, 12],
            "type": "pie",
        }
        expected_fig_data_visits = {
            "name": "",
            "labels": expected_x,
            "values": [20, 42, 28, 62],
            "type": "pie",
        }
        fig = self.sdf3.plot(kind="pie", x="date", subplots=True)
        self._check_fig_data(fig["data"][0], **expected_fig_data_sales)
        self._check_fig_data(fig["data"][1], **expected_fig_data_signups)
        self._check_fig_data(fig["data"][2], **expected_fig_data_visits)

        # not specify subplots
        with self.assertRaises(PySparkValueError) as pe:
            self.sdf3.plot(kind="pie", x="date")

        self.check_error(
            exception=pe.exception, errorClass="UNSUPPORTED_PIE_PLOT_PARAM", messageParameters={}
        )

        # y is not a numerical column
        with self.assertRaises(PySparkTypeError) as pe:
            self.sdf.plot.pie(x="int_val", y="category")

        self.check_error(
            exception=pe.exception,
            errorClass="PLOT_INVALID_TYPE_COLUMN",
            messageParameters={
                "col_name": "category",
                "valid_types": "NumericType",
                "col_type": "StringType",
            },
        )

    def test_box_plot(self):
        fig = self.sdf4.plot.box(column="math_score")
        expected_fig_data1 = {
            "boxpoints": "suspectedoutliers",
            "lowerfence": (5,),
            "mean": (50.0,),
            "median": (55,),
            "name": "math_score",
            "notched": False,
            "q1": (10,),
            "q3": (65,),
            "upperfence": (85,),
            "x": [0],
            "type": "box",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data1)

        fig = self.sdf4.plot(kind="box", column=["math_score", "english_score"])
        self._check_fig_data(fig["data"][0], **expected_fig_data1)
        expected_fig_data2 = {
            "boxpoints": "suspectedoutliers",
            "lowerfence": (55,),
            "mean": (72.5,),
            "median": (65,),
            "name": "english_score",
            "notched": False,
            "q1": (55,),
            "q3": (75,),
            "upperfence": (90,),
            "x": [1],
            "y": [[150, 15]],
            "type": "box",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data2)

        fig = self.sdf4.plot(kind="box")
        self._check_fig_data(fig["data"][0], **expected_fig_data1)
        self._check_fig_data(fig["data"][1], **expected_fig_data2)

        with self.assertRaises(PySparkValueError) as pe:
            self.sdf4.plot.box(column="math_score", boxpoints=True)
        self.check_error(
            exception=pe.exception,
            errorClass="UNSUPPORTED_PLOT_BACKEND_PARAM",
            messageParameters={
                "backend": "plotly",
                "param": "boxpoints",
                "value": "True",
                "supported_values": ", ".join(["suspectedoutliers", "False"]),
            },
        )
        with self.assertRaises(PySparkValueError) as pe:
            self.sdf4.plot.box(column="math_score", notched=True)
        self.check_error(
            exception=pe.exception,
            errorClass="UNSUPPORTED_PLOT_BACKEND_PARAM",
            messageParameters={
                "backend": "plotly",
                "param": "notched",
                "value": "True",
                "supported_values": ", ".join(["False"]),
            },
        )

    def test_kde_plot(self):
        fig = self.sdf4.plot.kde(column="math_score", bw_method=0.3, ind=5)
        expected_fig_data1 = {
            "mode": "lines",
            "name": "math_score",
            "orientation": "v",
            "xaxis": "x",
            "yaxis": "y",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data1)

        fig = self.sdf4.plot.kde(column=["math_score", "english_score"], bw_method=0.3, ind=5)
        self._check_fig_data(fig["data"][0], **expected_fig_data1)
        expected_fig_data2 = {
            "mode": "lines",
            "name": "english_score",
            "orientation": "v",
            "xaxis": "x",
            "yaxis": "y",
            "type": "scatter",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data2)
        self.assertEqual(list(fig["data"][0]["x"]), list(fig["data"][1]["x"]))

        fig = self.sdf4.plot.kde(bw_method=0.3, ind=5)
        self._check_fig_data(fig["data"][0], **expected_fig_data1)
        self._check_fig_data(fig["data"][1], **expected_fig_data2)
        self.assertEqual(list(fig["data"][0]["x"]), list(fig["data"][1]["x"]))

    def test_hist_plot(self):
        fig = self.sdf2.plot.hist(column="length", bins=4)
        expected_fig_data = {
            "name": "length",
            "x": [5.1625000000000005, 5.6875, 6.2125, 6.7375],
            "y": [2, 1, 1, 1],
            "text": ("[4.9, 5.425)", "[5.425, 5.95)", "[5.95, 6.475)", "[6.475, 7.0]"),
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data)

        fig = self.sdf2.plot.hist(column=["length", "width"], bins=4)
        expected_fig_data1 = {
            "name": "length",
            "x": [3.5, 4.5, 5.5, 6.5],
            "y": [0, 1, 2, 2],
            "text": ("[3.0, 4.0)", "[4.0, 5.0)", "[5.0, 6.0)", "[6.0, 7.0]"),
            "type": "bar",
        }
        self._check_fig_data(fig["data"][0], **expected_fig_data1)
        expected_fig_data2 = {
            "name": "width",
            "x": [3.5, 4.5, 5.5, 6.5],
            "y": [5, 0, 0, 0],
            "text": ("[3.0, 4.0)", "[4.0, 5.0)", "[5.0, 6.0)", "[6.0, 7.0]"),
            "type": "bar",
        }
        self._check_fig_data(fig["data"][1], **expected_fig_data2)

        fig = self.sdf2.plot.hist(bins=4)
        self._check_fig_data(fig["data"][0], **expected_fig_data1)
        self._check_fig_data(fig["data"][1], **expected_fig_data2)

    def test_process_column_param_errors(self):
        with self.assertRaises(PySparkTypeError) as pe:
            self.sdf4.plot.box(column="math_scor")

        self.check_error(
            exception=pe.exception,
            errorClass="PLOT_INVALID_TYPE_COLUMN",
            messageParameters={
                "col_name": "math_scor",
                "valid_types": "NumericType",
                "col_type": "None",
            },
        )

        with self.assertRaises(PySparkTypeError) as pe:
            self.sdf4.plot.box(column="student")

        self.check_error(
            exception=pe.exception,
            errorClass="PLOT_INVALID_TYPE_COLUMN",
            messageParameters={
                "col_name": "student",
                "valid_types": "NumericType",
                "col_type": "StringType",
            },
        )

    def test_backend(self):
        accessor = self.spark.range(2).plot
        backend = accessor._get_plot_backend()
        self.assertEqual(backend.__name__, "krishiv.sql.plot.plotly")

        with self.assertRaises(PySparkValueError) as pe:
            accessor._get_plot_backend("matplotlib")

        self.check_error(
            exception=pe.exception,
            errorClass="UNSUPPORTED_PLOT_BACKEND",
            messageParameters={"backend": "matplotlib", "supported_backends": "plotly"},
        )

    def test_unsupported_plot_kind(self):
        data = [Row(a=i, b=i + 1, c=i + 2, d=i + 3) for i in range(2000)]
        sdf = self.spark.createDataFrame(data)
        with self.assertRaises(PySparkValueError) as pe:
            sdf.plot(kind="bubble")

        self.check_error(
            exception=pe.exception,
            errorClass="UNSUPPORTED_PLOT_KIND",
            messageParameters={
                "plot_type": "bubble",
                "supported_plot_types": ", ".join(
                    sorted(
                        list(PySparkPlotAccessor.plot_data_map.keys())
                        + ["pie", "box", "kde", "density", "hist"]
                    )
                ),
            },
        )

    def test_topn_max_rows(self):
        with self.sql_conf({"spark.sql.pyspark.plotting.max_rows": "1000"}):
            sdf = self.spark.range(2500)
            pdf = PySparkTopNPlotBase().get_top_n(sdf)
            self.assertEqual(len(pdf), 1000)

    def test_sampled_plot_with_max_rows(self):
        data = [Row(a=i, b=i + 1, c=i + 2, d=i + 3) for i in range(2000)]
        sdf = self.spark.createDataFrame(data)
        pdf = PySparkSampledPlotBase().get_sampled(sdf)
        self.assertEqual(round(len(pdf) / 2000, 1), 0.5)


class DataFramePlotEdgeTests(ReusedSQLTestCase):
    def test_histogram_bins_of_a_decimal_column(self):
        for low, high in (("1.00", "3.00"), ("2.00", "2.00")):
            sdf = self.spark.sql(
                f"SELECT * FROM VALUES ({low}BD), ({high}BD) AS t(x)"
            )
            bins = PySparkHistogramPlotBase.get_bins(sdf, 2)
            expected = [1.0, 2.0, 3.0] if low != high else [1.5, 2.0, 2.5]
            self.assertEqual(bins, expected)

    def test_a_value_on_an_edge_and_a_null_in_a_histogram(self):
        # Bins are closed on the left, the last on both sides; a null is in none of them.
        sdf = self.spark.createDataFrame([(0.0,), (1.0,), (1.5,), (2.0,), (4.0,), (None,)], "v double")
        counts = PySparkHistogramPlotBase.compute_hist(sdf, [0.0, 1.0, 2.0, 3.0, 4.0])
        self.assertEqual([list(c) for c in counts], [[1, 2, 1, 1]])

    def test_a_value_outside_the_bins_is_refused(self):
        sdf = self.spark.createDataFrame([(5.0,)], "v double")
        with self.assertRaisesRegex(Exception, "out of the bins bounds"):
            PySparkHistogramPlotBase.compute_hist(sdf, [0.0, 1.0, 2.0])

    def test_box_keeps_the_1001_outliers_furthest_from_the_median(self):
        rows = [(0.0,)] * 9000 + [(float(1000 + i),) for i in range(1100)]
        fig = self.spark.createDataFrame(rows, "v double").plot.box(column="v")
        outliers = sorted(fig["data"][0]["y"][0])
        self.assertEqual((len(outliers), outliers[0], outliers[-1]), (1001, 1099.0, 2099.0))
