#!/usr/bin/env python3
"""Imports GetCoverage from a WCS server via requests.

SPDX-License-Identifier: GPL-3.0-or-later.

SPDX-FileCopyrightText: (c) 2023-2026 by mundialis GmbH & Co. KG and the
                        GRASS Development Team.
"""

__license__ = "GPL-3.0-or-later"
__author__ = "Anika Weinmann, Kim Kaiser"
__copyright__ = (
    "Copyright 2026 mundialis GmbH & Co. KG and the GRASS Development Team."
)
__maintainer__ = "mundialis GmbH & Co. KG"

# %module
# % description: Imports GetCoverage from a WCS server via requests.
# % keyword: raster
# % keyword: import
# % keyword: OGC web services
# % keyword: OGC WCS
# %end

# %option
# % key: url
# % type: string
# % description: Service URL (typically http://.../mapserv? )
# % required: yes
# %end

# %option G_OPT_V_OUTPUT
# % required: no
# %end

# %option
# % key: coverage
# % type: string
# % required: no
# % label: Coverage
# % description: Name of WCS layer (coverageid, layer, identifier...)
# %end

# %option
# % key: version
# % type: string
# % required: yes
# % multiple: no
# % answer: 2.0.1
# % label: WCS version
# % description: Version of WCS protocol, e.g. 1.0.0, 2.0.1, ... (default=2.0.1)
# %end

# %option
# % key: username
# % type: string
# % required: no
# % multiple: no
# % description: Username, file with username or environment variable name with username
# %end

# %option
# % key: password
# % type: string
# % required: no
# % multiple: no
# % description: Password, file with password or environment variable name with password
# %end

# %option
# % key: tile_size
# % type: string
# % required: no
# % multiple: no
# % answer: 1000
# % label: Tile size for downloading
# % description: If it is to large the download can fail; The download is depending on the tile_size and the resoulution of the coverage.
# %end

# %option
# % key: num_retry
# % type: integer
# % required: no
# % answer: 0
# % multiple: no
# % label: Maximum number of download retries
# %end

# %option
# % key: sort_attr
# % type: string
# % required: no
# % multiple: no
# % label: Name of attribute for sorting the granules
# %end

# %option
# % key: sort_order
# % type: string
# % required: no
# % multiple: no
# % options: A,D
# % label: Order for sorting the granules. A for ascending, or D for descending
# %end

# %option G_OPT_M_NPROCS
# % description: Number of cores for multiprocessing, -2 is the number of available cores - 1
# % answer: -2
# %end

# %flag
# % key: c
# % description: GetCapabilities of WCS
# %end

# %flag
# % key: d
# % description: DescribeCoverage of WCS Coverage
# %end

# %flag
# % key: l
# % description: List available Coverages of DescribeCoverage
# %end

# %rules
# % exclusive: output,-c,-d,-l
# % required: output,-c,-d,-l
# % collective: username,password
# % requires: coverage,-d,output,-l
# %end

# %rules
# % requires: sort_order,sort_attr
# %end

import atexit
import os
import sys
import xmltodict

from grass.script import core as grass
from grass.pygrass.utils import get_lib_path
from grass.script.utils import try_rmdir

try:
    from grass_gis_helpers.general import set_nprocs
    from grass_gis_helpers.cleanup import general_cleanup
    from grass_gis_helpers.tiling import create_grid
    from grass_gis_helpers.parallel import (
        patching_raster_results,
        run_module_parallel,
    )
except ImportError:
    grass.fatal(
        _(
            "Please check if the python library grass_gis_helpers is "
            "installed or install it with: <pip install grass-gis-helpers>"
        )
    )

# import module library
path = get_lib_path(modname="r.in.wcs.m", libname="r_in_wcs_lib")
if path is None:
    grass.fatal("Unable to find the r.in.wcs library directory.")
sys.path.append(path)
try:
    # pylint: disable=import-outside-toplevel,no-name-in-module
    from r_in_wcs_lib import (
        set_url,
        get_xml_data,
    )
except Exception as imp_err:
    grass.fatal(f"r_in_wcs_lib could not be imported: {imp_err}")
   
# initialize global vars
LOCATION_PATH = None
MAPSET_NAMES = []
NPROCS = None
ID = grass.tempname(12)
ORIG_REGION = f"original_region_{ID}"

RM_VECTORS = []
rm_dirs = []

def cleanup():
    """Cleanup function"""
    general_cleanup(
        orig_region=ORIG_REGION,
        rm_vectors=RM_VECTORS,
        rm_dirs=rm_dirs,
    )

def main():
    """Main function of r.in.wcs"""
    global MAPSET_NAMES, LOCATION_PATH, NPROCS

    wcs_url = options["url"]
    coverage = options["coverage"]
    version = options["version"]
    NPROCS = set_nprocs(options["nprocs"])

    # save original region
    grass.run_command("g.region", save=ORIG_REGION, quiet=True)
    
    # set request url for  GetCapabilities and DescribeCoverage
    url, msg = set_url(wcs_url, coverage, version)
    pretty_xml = get_xml_data(url, options["username"], options["password"])
    parsedresp = xmltodict.parse(pretty_xml)
    if flags["c"] or flags["d"]:
        print(f"{msg}:\n{pretty_xml}")

    # get list of Coverages
    elif flags["l"]: 
        if version == "1.0.0":
            coverages = [
                cov ["label"]
                for cov in parsedresp["WCS_Capabilities"]["ContentMetadata"]["CoverageOfferingBrief"]
            ]
        elif version.startswith("1.1"):
            coverages = [
                cov["Identifier"]
                for cov in parsedresp["Capabilities"]["Contents"]["CoverageSummary"]
            ]
        elif version.startswith("2.0"):
            coverages = [
                cov["wcs:CoverageId"]
                for cov in parsedresp["wcs:Capabilities"]["wcs:Contents"]["wcs:CoverageSummary"]
            ] 
        print("\n".join(coverages))

    # GetCoverage via r.in.wcs.worker
    elif options["output"]:
        module_kwargs = {
            "url": wcs_url,
            "output": options["output"],
            "coverage": coverage,
            "version": version,
            "username": options["username"],
            "password": options["password"],
            "num_retry": options["num_retry"],
            "orig_region": ORIG_REGION,
        }
        if options["sort_attr"]:
            module_kwargs["sort_attr"] = options["sort_attr"]
            if options["sort_order"]:
                module_kwargs["sort_order"] = options["sort_order"]
        if version == "2.0.1":
            module_kwargs["axis_label"] = parsedresp[
                "wcs:CoverageDescriptions"
            ]["wcs:CoverageDescription"]["gml:boundedBy"]["gml:Envelope"][
            "@axisLabels"
            ]

        # create tiles
        tiles_list = create_grid(options["tile_size"], "wcs_grid", ID)
        RM_VECTORS.extend(tiles_list)

        # run worker module parallel
        MAPSET_NAMES, LOCATION_PATH = run_module_parallel(
            "r.in.wcs.worker",
            module_kwargs,
            tiles_list,
            NPROCS,
            ID,
            # parallel=False,
        )
        if len(MAPSET_NAMES) != len(tiles_list):
            return 1
        patching_raster_results(MAPSET_NAMES, options["output"])
        rm_dirs.append(os.path.join(MAPSET_NAMES, LOCATION_PATH))
        grass.message(_(f"Ouput raster map {options['output']} created."))


if __name__ == "__main__":
    options, flags = grass.parser()
    atexit.register(cleanup)
    main()
