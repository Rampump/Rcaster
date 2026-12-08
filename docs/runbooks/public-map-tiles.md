# Public Map Tile Configuration

RCaster renders mountpoint markers as an SVG overlay on standard `{z}/{x}/{y}`
XYZ tiles. The data coordinates in STR are WGS-84. Choose the tile coordinate
system explicitly; do not display WGS-84 markers directly on GCJ-02 tiles.

The unified public portal always exposes two built-in choices in the upper-right
map toolbar:

- `osm`: OpenStreetMap in WGS-84.
- `amap`: an AMap-compatible GCJ-02 XYZ endpoint.

`GET /api/v1/public/map/config` returns both choices in `map_options`,
`selected`, and the current `tiles` object. The browser remembers the last
choice. A different configured `public_map_tiles` remains available as the
`custom` option and stays the page's initial map when no saved choice exists.

## OpenStreetMap / WGS-84

Use OSM for global CRTK.NET coverage:

```json
{
  "public_map_tiles": {
    "url_template": "https://tile.openstreetmap.de/{z}/{x}/{y}.png",
    "fallback_url_templates": [
      "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
      "https://basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}.png",
      "https://a.tile.openstreetmap.fr/osmfr/{z}/{x}/{y}.png"
    ],
    "attribution": "© OpenStreetMap contributors",
    "min_zoom": 0,
    "max_zoom": 19,
    "coordinate_system": "wgs84"
  }
}
```

OSM's public tile service is suitable for light validation. A production
deployment should follow the OSM tile usage policy or use an OSM-compatible
commercial/self-hosted provider.

## AMap road map / GCJ-02

For a China-region deployment, an AMap road-map XYZ endpoint can be used:

```json
{
  "public_map_tiles": {
    "url_template": "https://webrd01.is.autonavi.com/appmaptile?lang=zh_cn&size=1&scale=1&style=8&x={x}&y={y}&z={z}",
    "attribution": "© 高德地图",
    "min_zoom": 0,
    "max_zoom": 18,
    "coordinate_system": "gcj02"
  }
}
```

When `coordinate_system=gcj02`, RCaster converts WGS-84 STR coordinates to
GCJ-02 for marker display and converts viewport bounds back to WGS-84 before
querying the map API. This keeps CRTK/RTCM-derived stations aligned with AMap
tiles inside China.

AMap public tile endpoints, quotas and usage terms can change. Confirm the
current provider terms before production use, or replace the template with a
licensed/self-hosted tile service.

The portal starts at a global overview and does not auto-zoom to the first
station batch. Users can zoom or pan manually. AMap road-map coverage is not
uniform worldwide; OpenStreetMap remains available for global coverage.

The map API still stores and serves WGS-84 coordinates. The coordinate system
setting only affects browser tile alignment.
