// Public basemaps for modest internal interactive use, not bulk/offline download.
// Respect provider caching, attribution and Referer policy; no credentials here.
export const basemaps = {
  osm: {
    url: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
    maxZoom: 19,
    attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a>',
    policy: 'https://operations.osmfoundation.org/policies/tiles/',
  },
  topo: {
    url: 'https://a.tile.opentopomap.org/{z}/{x}/{y}.png',
    maxZoom: 17,
    attribution: 'Map data &copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap contributors</a>, SRTM | Map style &copy; <a href="https://opentopomap.org">OpenTopoMap</a> (<a href="https://creativecommons.org/licenses/by-sa/3.0/">CC-BY-SA</a>)',
    policy: 'https://opentopomap.org/about#verwendung',
  },
}
export type BasemapKey = keyof typeof basemaps | 'none'
