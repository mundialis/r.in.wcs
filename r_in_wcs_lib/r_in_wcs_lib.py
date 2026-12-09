#!/usr/bin/env python3
#
############################################################################
#
# MODULE:      Library for r.in.wcs and r.in.wcs.worker
# AUTHOR(S):   Anika Weinmann
#
# PURPOSE:     Library for r.in.wcs and r.in.wcs.worker
# COPYRIGHT:   (C) 2023 by Anika Weinmann, mundialis GmbH & Co. KG and the
#              GRASS Development Team
#
#  This program is free software; you can redistribute it and/or modify
#  it under the terms of the GNU General Public License as published by
#  the Free Software Foundation; either version 2 of the License, or
#  (at your option) any later version.
#
#  This program is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU General Public License for more details.
#
#############################################################################

import os

import requests
from requests.auth import HTTPBasicAuth
from requests.exceptions import RequestException, HTTPError

from bs4 import BeautifulSoup
from pyproj import CRS

import grass.script as grass


def set_url(
    wcs_url,
    coverage=None,
    version="2.0.1",
    EPSGCODE=None,
    axis_label=None,
    output=None,
    sortby_attr=None,
    sortby_order="D",
):
    """Function to set the url for service.
    
    Args:
        wcs_url (str): base of url for request
        coverage (str): Name of WCS layer (coverageid, layer, identifier...)
        version (str): Version of WCS protocol
        EPSGCODE (str): CRS from current region

    Returns:
        url (str): WCS url with request
    
    """

    # WCS version 1.0.0
    if version == "1.0.0":

        # WCS - GetCapabilities
        if coverage is None or coverage == "":
            url = f"{wcs_url}service=WCS&version={version}&request=GetCapabilities"
            grass.debug(url)
            msg = f"GetCapabilities of {url}"

        # WCS - DescribeCoverage
        elif output is None:
            url = (
                f"{wcs_url}service=WCS&version={version}&request=DescribeCoverage&"
                f"Coverage={coverage}"
            )
            grass.debug(url)
            msg = f"DescribeCoverage of {url}"

        # WCS - GetCoverage
        else:
            # BBOX Reihenfolge bei 1.0.0 immer X/Y, unabhängig von CRS
            reg = grass.region()
            reg_ns = [float(reg["n"]), float(reg["s"])]
            reg_ew = [float(reg["e"]), float(reg["w"])]
            bbox = (f"{min(reg_ew)},{min(reg_ns)},{max(reg_ew)},{max(reg_ns)}")
            # width/height
            ns_res = reg["nsres"]
            ew_res = reg["ewres"]
            url = (
                f"{wcs_url}service=WCS&version={version}&request=GetCoverage&"
                f"Coverage={coverage}&Crs=EPSG:{EPSGCODE}&BBox={bbox}&"
                f"Width={ew_res}&Height={ns_res}&format=image/tiff"
            )
            if sortby_attr:
                url += f"&sortBy={sortby_attr} {sortby_order}".replace(" ", "%20")
            grass.debug(url)
            msg = None

    # WCS version 1.1.0, 1.1.1, 1.1.2
    elif version.startswith("1.1"):

        # WCS - GetCapabilities
        if coverage is None or coverage == "":
            url = f"{wcs_url}service=WCS&version={version}&request=GetCapabilities"      
            grass.debug(url)
            msg = f"GetCapabilities of {url}"

        # WCS - DescribeCoverage
        elif output is None:
            url = (
                f"{wcs_url}service=WCS&version={version}&request=DescribeCoverage&"
                f"Identifier={coverage}"
            )
            grass.debug(url)
            msg = f"DescribeCoverage of {url}"

        # WCS - GetCoverage
        else:
            # BoundingBox Reihenfolge von CRS abhängig
            axis_order = [
                axis.abbrev
                for axis in CRS.from_user_input(EPSGCODE).axis_info
            ]
            # XY
            reg = grass.region()
            reg_ns = [float(reg["n"]), float(reg["s"])]
            reg_ew = [float(reg["e"]), float(reg["w"])]

            # Lon Lat
            ll_reg = grass.parse_command("g.region", flags="bg", quiet=True)
            ll_reg_ns = [float(ll_reg["ll_n"]), float(ll_reg["ll_s"])]
            ll_reg_ew = [float(ll_reg["ll_e"]), float(ll_reg["ll_w"])]

            if axis_order in ("E N", "X Y"):
                bbox = (
                    f"{min(reg_ew)},{min(reg_ns)},{max(reg_ew)},{max(reg_ns)}"
                )

            elif axis_order in ("N E", "Y X"):
                bbox = (
                    f"{min(reg_ns)},{min(reg_ew)},{max(reg_ns)},{max(reg_ew)}"
                )

            elif axis_order == "Lat Long":
                bbox = (
                    f"{min(ll_reg_ns)},{min(ll_reg_ew)},"
                    f"{max(ll_reg_ns)},{max(ll_reg_ew)}"
                )

            elif axis_order == "Long Lat":
                bbox = (
                    f"{min(ll_reg_ew)},{min(ll_reg_ns)},"
                    f"{max(ll_reg_ew)},{max(ll_reg_ns)}"
                )
            url = (
                f"{wcs_url}service=WCS&version={version}&request=GetCoverage&"
                f"Identifier={coverage}&BoundingBox={bbox},"
                f"urn:ogc:def:crs:EPSG::{EPSGCODE}&format=image/tiff"
            )
            if sortby_attr:
                url += (
                    f"&sortBy={sortby_attr} {sortby_order}".replace(" ", "%20")
                )
            grass.debug(url)
            msg = None

    # WCS version 2.0.1
    elif version.startswith("2.0"):

        # WCS - GetCapabilities
        if coverage is None or coverage == "":
            url = f"{wcs_url}service=WCS&version={version}&request=GetCapabilities"     
            grass.debug(url)
            msg = f"GetCapabilities of {url}"

        # WCS - DescribeCoverage
        elif output is None:
            url = (
                f"{wcs_url}service=WCS&version={version}&request=DescribeCoverage&"
                f"CoverageId={coverage}"
            )
            grass.debug(url)
            msg = f"DescribeCoverage of {url}"

        # WCS - GetCoverage
        else:
            # Reihenfolge von subset abhängig, Subset wird aus xml ausgelesen
            if axis_label == "E N":
                reg = grass.region()
                reg_ns = [float(reg["n"]), float(reg["s"])]
                reg_ew = [float(reg["e"]), float(reg["w"])]
                subset = (
                    f"&subset=N({min(reg_ns)},{max(reg_ns)})"
                    f"&subset=E({min(reg_ew)},{max(reg_ew)})"
                )
            elif axis_label == "Lat Long":
                reg = grass.parse_command("g.region", flags="bg", quiet=True)
                reg_ns = [float(reg["ll_n"]), float(reg["ll_s"])]
                reg_ew = [float(reg["ll_e"]), float(reg["ll_w"])]
                subset = (
                    f"&subset=Lat({min(reg_ns)},{max(reg_ns)})"
                    f"&subset=Long({min(reg_ew)},{max(reg_ew)})"
                )
            else:
                grass.fatal(_("Subset not yet supported."))
            url = (
                f"{wcs_url}service=WCS&version={version}&request=GetCoverage&"
                f"CoverageId={coverage}{subset}&format=image/tiff"
            )
            if sortby_attr:
                url += f"&sortBy={sortby_attr} {sortby_order}".replace(" ", "%20")
            grass.debug(url)
            msg = None
    return url, msg


def get_user_pw(user_inp, password_inp):
    """Function to get the username and password from option, file or
    environment variable"""
    if user_inp and password_inp:
        grass.message(_("Getting username and password..."))
        if os.path.isfile(user_inp):
            with open(user_inp, encoding="UTF-8") as user_f:
                filecontent = user_f.read()
                user = filecontent.strip()
        elif user_inp in os.environ:
            user = os.environ[user_inp]
        else:
            user = user_inp

        if os.path.isfile(password_inp):
            with open(password_inp, encoding="UTF-8") as pw_f:
                filecontent = pw_f.read()
                password = filecontent.strip()
        elif password_inp in os.environ:
            password = os.environ[password_inp]
        else:
            password = password_inp

        return user, password


def get_xml_data(url, user, password):
    """Function to get the xml data from url"""
    try:
        if user:
            response = requests.get(
                url,
                auth=HTTPBasicAuth(*get_user_pw(user, password)),
            )
        else:
            response = requests.get(url)
        resp_status = response.status_code
        if resp_status != 200:
            grass.fatal(
                _(f"Error code {resp_status} with error:\n {response.reason}")
            )
        out = response.content
    # pylint: disable=E1101
    except HTTPError as http_e:
        # GTC WFS request HTTP failure
        grass.fatal(
            _(
                "The server couldn't fulfill the request.\n"
                f"Error code: {http_e.code}"
            )
        )
    # pylint: disable=E1101
    except RequestException as e:
        grass.fatal(_(f"Failed to reach the server.\nReason: {e.reason}"))
    xml_out = BeautifulSoup(out, "xml")
    return xml_out.prettify()
