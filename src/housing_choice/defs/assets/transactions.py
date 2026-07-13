from pathlib import Path

import geopandas as gpd
import pandas as pd

import dagster as dg
from housing_choice.defs.resources import PathResource


def _clean_fracc_col(column: pd.Series) -> pd.Series:
    return (
        column.str.casefold()
        .str.normalize("NFKD")
        .str.encode("ascii", errors="ignore")
        .str.decode("utf-8")
        .str.replace(r"fracc(\.|ionamiento)?", "", regex=True)
        .str.replace("desarrollo urbano", "")
        .str.strip()
    )


def _merge_and_concat(
    frame: gpd.GeoDataFrame,
    mask: pd.Series,
    *,
    name: str,
    name_detail: str,
    access: str,
) -> gpd.GeoDataFrame:
    merged_row = (
        pd.Series(
            {
                "name": name,
                "name_detail": name_detail,
                "geometry": frame.loc[mask, "geometry"].union_all(),
                "access": access,
            },
        )
        .to_frame()
        .transpose()
    )
    return pd.concat(
        [
            frame.loc[~mask],
            merged_row,
        ],
        ignore_index=True,
    ).pipe(lambda output: gpd.GeoDataFrame(output, geometry="geometry", crs=frame.crs))


@dg.asset(
    key=["transactions_clean"],
    io_manager_key="dataframe_manager",
    group_name="transactions",
)
def transactions_clean(path_resource: PathResource) -> pd.DataFrame:
    in_path = Path(path_resource.in_path)
    raw_transactions_path = (
        in_path / "Analytics - RPPC - Interés Social - 2020 a 2025.xlsx"
    )
    raw_transactions = pd.read_excel(
        raw_transactions_path,
        usecols=[
            "Fecha de operación",
            "Inmobiliaria",
            "Valor de operación",
            "Superficie",
            "Categoría",
            "Dirección",
            "Fraccionamiento",
        ],
    )

    return (
        raw_transactions.rename(
            columns={
                "Fecha de operación": "purchase_date",
                "Inmobiliaria": "agency",
                "Valor de operación": "price",
                "Superficie": "area_m2",
            },
        )
        .loc[
            lambda frame: frame["Categoría"].isin(
                ("Compraventa Exe", "Competencia inmobiliaria")
            )
        ]
        .drop(columns=["Categoría"])
        .dropna(subset=["Dirección"])
        .rename(columns={"Dirección": "address"})
        .assign(
            address=lambda frame: (
                _clean_fracc_col(frame["address"])
                .replace(
                    {
                        "angeles de puebla segunda seccion": "angeles de puebla",
                        "la condesa seccion oleaga ampliacion": (
                            "la condesa seccion oleaga"
                        ),
                    },
                )
                .where(
                    lambda series: ~series.str.startswith("rincones de puebla"),
                    "rincones de puebla",
                )
                .where(
                    lambda series: ~series.str.startswith("mision de puebla"),
                    "mision de puebla",
                )
            ),
        )
    )


@dg.asset(
    key=["neighborhoods_clean"],
    io_manager_key="geodataframe_manager",
    group_name="neighborhoods",
)
def neighborhoods_clean(
    path_resource: PathResource,
    transactions_clean: pd.DataFrame,
) -> gpd.GeoDataFrame:
    neighborhoods_raw = (
        gpd.read_file(
            Path(path_resource.in_path) / "lim_cols_cp.zip",
            columns=["COLONIAS", "Col_Secc", "ACCESO", "geometry"],
        )
        .dropna(subset=["COLONIAS"])
        .rename(
            columns={
                "COLONIAS": "name",
                "Col_Secc": "name_detail",
                "ACCESO": "access",
            },
        )
    )

    neighborhoods = neighborhoods_raw.assign(
        name=lambda frame: _clean_fracc_col(frame["name"]).replace(
            {"condominios villanova": "condominio villanova"},
        ),
        name_detail=lambda frame: (
            _clean_fracc_col(frame["name_detail"])
            .fillna(frame["name"])
            .replace({"condominios villanova": "condominio villanova"})
        ),
    )

    source_crs = neighborhoods.crs
    if source_crs is None:
        msg = "Neighborhood source CRS is missing"
        raise ValueError(msg)

    parajes_mask = neighborhoods["name"] == "parajes de puebla"
    parajes_neighborhoods = neighborhoods.loc[parajes_mask]
    parajes_first = parajes_neighborhoods.loc[
        parajes_neighborhoods["name_detail"] == "parajes de puebla"
    ].iloc[0]
    parajes_second = pd.Series(
        {
            "name": "parajes de puebla",
            "name_detail": "parajes de puebla segunda seccion",
            "geometry": parajes_neighborhoods.loc[
                parajes_neighborhoods["name_detail"] != "parajes de puebla",
                "geometry",
            ].union_all(),
            "access": "LIBRE",
        },
    )
    parajes_combined = pd.concat(
        [parajes_first, parajes_second],
        axis=1,
        ignore_index=True,
    ).transpose()
    neighborhoods = gpd.GeoDataFrame(
        pd.concat(
            [neighborhoods.loc[~parajes_mask], parajes_combined],
            ignore_index=True,
        ),
        geometry="geometry",
        crs=source_crs,
    )

    neighborhoods = _merge_and_concat(
        neighborhoods,
        neighborhoods["name"] == "valle oriente",
        name="valle oriente",
        name_detail="valle oriente",
        access="LIBRE",
    )
    neighborhoods = _merge_and_concat(
        neighborhoods,
        neighborhoods["name_detail"] == "sol de puebla",
        name="sol de puebla",
        name_detail="sol de puebla",
        access="LIBRE",
    )
    neighborhoods = _merge_and_concat(
        neighborhoods,
        neighborhoods["name"] == "quinta granada",
        name="quinta granada",
        name_detail="quinta granada",
        access="RESTRINGIDO",
    )
    neighborhoods = _merge_and_concat(
        neighborhoods,
        neighborhoods["name"] == "villa toledo",
        name="villa toledo",
        name_detail="villa toledo",
        access="RESTRINGIDO",
    )

    valle_mask = neighborhoods["name"].str.contains("valle de puebla")
    valle_neighborhoods = neighborhoods.loc[valle_mask].assign(
        name_detail=lambda frame: frame["name_detail"].str.replace(
            "etapa",
            "seccion",
        ),
    )
    neighborhoods = gpd.GeoDataFrame(
        pd.concat(
            [neighborhoods.loc[~valle_mask], valle_neighborhoods],
            ignore_index=True,
        ),
        geometry="geometry",
        crs=source_crs,
    )
    neighborhoods = _merge_and_concat(
        neighborhoods,
        neighborhoods["name_detail"] == "valle de puebla sexta seccion",
        name="valle de puebla",
        name_detail="valle de puebla sexta seccion",
        access="LIBRE",
    )

    retained_mask = neighborhoods["name_detail"].isin(transactions_clean["address"])
    return (
        neighborhoods.loc[retained_mask]
        .pipe(
            lambda frame: gpd.GeoDataFrame(frame, geometry="geometry", crs=source_crs)
        )
        .to_crs("EPSG:6372")
        .reset_index(drop=True)
    )
