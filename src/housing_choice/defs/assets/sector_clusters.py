from pathlib import Path
from typing import TYPE_CHECKING, cast

import geopandas as gpd
import pandas as pd
from cfc_dagster_utils.resources import PostgresResource

import dagster as dg
from housing_choice.defs.resources import PathResource
from housing_choice.sector_clusters import (
    SectorClusterResult,
    build_sector_cluster_analysis,
    build_semantic_sector_cluster_configs,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine


def _sector_cluster_neighborhood_features(
    neighborhoods_clean: gpd.GeoDataFrame,
    sector_cluster_results: list[SectorClusterResult],
) -> gpd.GeoDataFrame:
    sector_cluster_neighborhood_feature_frame = pd.concat(
        [result.neighborhood_feature_frame for result in sector_cluster_results],
        axis=1,
    )
    sector_cluster_feature_cols = [
        column
        for result in sector_cluster_results
        for column in result.cluster_feature_cols
    ]
    return gpd.GeoDataFrame(
        neighborhoods_clean[["name", "name_detail", "geometry"]]
        .set_index("name_detail")
        .join(sector_cluster_neighborhood_feature_frame)
        .reset_index()
        .loc[:, ["name", "name_detail", *sector_cluster_feature_cols, "geometry"]],
        geometry="geometry",
        crs=neighborhoods_clean.crs,
    )


@dg.asset(
    key=["sector_cluster_neighborhood_features"],
    io_manager_key="geodataframe_manager",
    group_name="sector_clusters",
)
def sector_cluster_neighborhood_features(
    neighborhoods_clean: gpd.GeoDataFrame,
    path_resource: PathResource,
    postgres_resource: PostgresResource,
) -> gpd.GeoDataFrame:
    data_path = Path(path_resource.out_path).parent
    sector_cluster_configs = build_semantic_sector_cluster_configs(
        data_path / "processed",
    )
    sector_cluster_results = [
        build_sector_cluster_analysis(
            neighborhoods_clean,
            cast("Engine", postgres_resource),
            config,
        )
        for config in sector_cluster_configs
    ]
    return _sector_cluster_neighborhood_features(
        neighborhoods_clean,
        sector_cluster_results,
    )
