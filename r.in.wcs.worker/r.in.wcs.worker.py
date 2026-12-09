#!/usr/bin/env python3
"""Worker addon of r.in.wcs which imports GetCoverage from a WCS server via requests.

SPDX-License-Identifier: GPL-3.0-or-later.

SPDX-FileCopyrightText: (c) 2023-2026 by mundialis GmbH & Co. KG and the
                        GRASS Development Team.
"""

__license__ = "GPL-3.0-or-later"
__author__ = "Anika Weinmann, Lina Krisztian, Kim Kaiser"
__copyright__ = (
    "Copyright 2026 mundialis GmbH & Co. KG and the GRASS Development Team."
)
__maintainer__ = "mundialis GmbH & Co. KG"

# %module
# % description: Worker addon of r.in.wcs which imports GetCoverage from a WCS server via requests.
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
# %end

# %option
# % key: coverage
# % type: string
# % required: yes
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
# % key: new_mapset
# % type: string
# % required: yes
# % multiple: no
# % label: Name of new mapset for parallel processing
# %end

# %option
# % key: orig_region
# % required: yes
# % description: Original region
# %end

# %option
# % key: axis_label
# % type: string
# % required: yes
# % multiple: no
# % label: Type for subset settings e.g. "Lat Long"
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

# %rules
# % collective: username,password
# %end

# %rules
# % requires: sort_order,sort_attr
# %end

import atexit
import os
from time import sleep
import sys

import requests
from requests.auth import HTTPBasicAuth
from requests.exceptions import RequestException

from grass.script import core as grass
from grass.pygrass.utils import get_lib_path

try:
    from grass_gis_helpers.mapset import switch_to_new_mapset
    from grass_gis_helpers.validation import get_gdalinfo_returncodes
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
        get_user_pw,
    )
except Exception as imp_err:
    grass.fatal(f"r_in_wcs_lib could not be imported: {imp_err}")

# initialize global vars
RM_FILES = []


def cleanup():
    """Cleanup function"""
    for file in RM_FILES:
        if os.path.isfile(file):
            grass.try_remove(file)


def main():  # noqa: PLR0912
    """Main function of r.in.wcs"""

    wcs_url = options["url"]
    coverage = options["coverage"]
    version = options["version"]
    orig_region = options["orig_region"]
    num_retry_max = int(options["num_retry"])
    new_mapset = options["new_mapset"]
    EPSGCODE = int(grass.parse_command("g.proj",flags="g")["srid"].split(":")[1])

    # switch to new mapset for parallel processing
    new_mapset = options["new_mapset"]
    gisrc, newgisrc, old_mapset = switch_to_new_mapset(new_mapset)

    # set region
    grass.run_command("g.region", region=f"{orig_region}@{old_mapset}")
    
    # add sorting to request url
    kwargs = {}
    if options["sort_attr"]:
        kwargs["sortby_attr"] = options["sort_attr"]
        if options["sort_order"]:
            kwargs["sortby_order"] = options["sort_order"]
    if version == "2.0.1":
        kwargs["axis_label"] = options["axis_label"]

    url = set_url(
        wcs_url,
        coverage,
        version,
        EPSGCODE,
        out=options["output"],
        **kwargs,
    )[0]

    grass.message(_("Retrieving data..."))
    tif = grass.tempfile()
    os.remove(tif)
    tif = tif.replace(".0", ".tif")
    RM_FILES.append(tif)

    num_retry = 0
    while num_retry <= num_retry_max:
        try:
            if options["username"]:
                response = requests.get(
                    url,
                    auth=HTTPBasicAuth(
                        *get_user_pw(options["username"], options["password"])
                    ),
                )
            else:
                response = requests.get(url)
            resp_status = response.status_code
            if resp_status != 200:
                grass.fatal(
                    _(
                        f"Error code {resp_status} "
                        f"with error:\n {response.reason}"
                    )
                )
            with open(tif, "wb") as f:
                f.write(response.content)
            gdalinfo_err, gdalinfo_returncode = get_gdalinfo_returncodes(tif)
            if (
                gdalinfo_returncode != 0
                or ("TIFFReadEncodedStrip" in gdalinfo_err)
                or ("TIFFReadEncodedTile" in gdalinfo_err)
            ):
                if num_retry == num_retry_max:
                    grass.fatal(
                        _(
                            "Failed to download tif after "
                            f"{num_retry_max} retries."
                        )
                    )
                grass.warning(
                    _(
                        f"Broken tif downloaded, with error {gdalinfo_err}."
                        " Try to re-download. Retry "
                        f"{num_retry}/{num_retry_max} ..."
                    )
                )
                sleep(5)
                os.remove(tif)
                num_retry += 1
            else:
                break
        # pylint: disable=E1101
        except RequestException as e:
            if num_retry == num_retry_max:
                grass.fatal(
                    _(
                        f"Failed to reach the server.\nURL: {url} "
                        f"after {num_retry_max} retries."
                    )
                )
            grass.warning(
                _(
                    f"Failed to reach the server.\nURL: {url}. With Error {e}. "
                    f"Retry {num_retry}/{num_retry_max} ..."
                )
            )
            sleep(5)
            num_retry += 1

    grass.run_command("r.import", input=tif, output=options["output"])
    grass.message(
        _(f"WCS Coverage {coverage} is imported as {options['output']}")
    )
    # set GISRC to original gisrc and delete newgisrc
    os.environ["GISRC"] = gisrc
    grass.try_remove(newgisrc)
    grass.message(
        _(f"Calculation of r.in.wcs.worker for subset {options['orig_region']} DONE")
    )


if __name__ == "__main__":
    options, flags = grass.parser()
    atexit.register(cleanup)
    main()
