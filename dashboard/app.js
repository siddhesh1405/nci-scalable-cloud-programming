const ROUTES_API = "/api/routes";
const REFRESH_INTERVAL_MS = 30000;
const LIVE_TRIPS_DISPLAY_LIMIT = 100;
const LIVE_TRIPS_SEARCH_LIMIT = 500;
const SEARCH_DEBOUNCE_MS = 300;

let liveTrips = [];
let routes = [];
let currentView = "overview";
let selectedTripId = null;
let liveTripsLoaded = false;
let routesLoaded = false;
let isLoadingLiveTrips = false;
let isLoadingRoutes = false;
let isLoadingTripDetails = false;
let tripDetailsRequestToken = 0;
let charts = {};
let lastDashboardRefresh = null;
let liveTripsTotalCount = 0;
let liveTripsDelayedCount = 0;
let liveTripsSevereCount = 0;
let liveTripsAverageDelay = null;
let latestFeedTimestamp = null;
let liveTripSearchTerm = "";
let liveTripSearchDebounceTimer = null;

// Journey Map state. The Leaflet map itself is created once and reused for
// every trip - only its layers change. Keeping the route/stops/vehicle as
// separate named layers (rather than one mixed bag) is what lets the
// vehicle marker be moved on its own without redrawing everything else.
let map = null;
let journeyRouteLayer = null;
let journeyStopsLayer = null;
let journeyVehicleMarker = null;
let journeyMapTripId = null;

const ROUTABLE_VIEWS = ["overview", "live-trips", "routes", "analytics"];

const viewText = {
    overview: ["Overview", "Realtime public transport network monitoring"],
    "live-trips": ["Live Trips", "Realtime service information by route"],
    routes: ["Routes", "Historical and realtime route analytics"],
    analytics: ["Analytics", "Route delay comparisons"],
    "trip-details": ["Trip Details", "Scheduled journey with available realtime stop updates"]
};

const pageTitle = document.getElementById("pageTitle");
const pageSubtitle = document.getElementById("pageSubtitle");
const lastUpdated = document.getElementById("lastUpdated");
const latestFeedEvent = document.getElementById("latestFeedEvent");
const feedStatusIndicator = document.getElementById("feedStatusIndicator");
const feedStatusText = document.getElementById("feedStatusText");
const refreshButton = document.getElementById("refreshButton");
const retryButton = document.getElementById("retryButton");
const messagePanel = document.getElementById("messagePanel");
const messageText = document.getElementById("messageText");

document.addEventListener("DOMContentLoaded", () => {
    setupNavigation();
    setupControls();
    window.addEventListener("hashchange", applyRoute);
    applyRoute();

    setInterval(() => {
        if (currentView === "overview" || currentView === "live-trips") {
            loadLiveTrips(false);
        } else if (currentView === "trip-details" && selectedTripId) {
            loadTripDetails(selectedTripId, false);
        }
    }, REFRESH_INTERVAL_MS);
});

// --- URL hash routing -------------------------------------------------
// Keeps the URL in sync with the current view/trip so a browser refresh
// (or a direct link) reopens the same place instead of always landing
// back on Overview. showView() and openTripDetails() are the only two
// places that write the hash; everything else just reads it.

function setLocationHash(hash) {
    if (window.location.hash !== hash) {
        window.location.hash = hash;
    }
}

function parseRoute(hash) {
    const tripMatch = hash.match(/^#\/trips\/(.+)$/);

    if (tripMatch) {
        const tripId = decodeURIComponent(tripMatch[1]);

        if (tripId) {
            return { type: "trip", tripId };
        }
    }

    const viewMatch = hash.match(/^#\/([a-z-]+)$/);
    const view = viewMatch ? viewMatch[1] : "";

    if (ROUTABLE_VIEWS.includes(view)) {
        return { type: "view", view };
    }

    // Unknown or missing hash - fall back to Overview.
    return { type: "view", view: "overview" };
}

function applyRoute() {
    const route = parseRoute(window.location.hash);

    if (route.type === "trip") {
        openTripDetails(route.tripId);
    } else {
        showView(route.view);
    }
}

function setupNavigation() {
    document.querySelectorAll(".nav-link").forEach(button => {
        button.addEventListener("click", () => showView(button.dataset.view));
    });
}

function setupControls() {
    refreshButton.addEventListener("click", () => {
        if (currentView === "routes" || currentView === "analytics") {
            loadRoutes(true);
        } else if (currentView === "trip-details" && selectedTripId) {
            loadTripDetails(selectedTripId);
        } else {
            loadLiveTrips(true);
        }
    });

    retryButton.addEventListener("click", () => {
        if (currentView === "routes" || currentView === "analytics") {
            loadRoutes(true);
        } else if (currentView === "trip-details" && selectedTripId) {
            loadTripDetails(selectedTripId);
        } else {
            loadLiveTrips(true);
        }
    });

    document.getElementById("liveTripSearch").addEventListener("input", onLiveTripSearchInput);
    document.getElementById("liveTripStatus").addEventListener("change", renderLiveTripsTable);
    document.getElementById("routeSearch").addEventListener("input", renderRoutesTable);
    document.getElementById("routeStatusFilter").addEventListener("change", renderRoutesTable);
    document.getElementById("routeSort").addEventListener("change", renderRoutesTable);
    document.getElementById("backToLiveTripsButton").addEventListener("click", () => showView("live-trips"));
    document.getElementById("closeRoutePanelButton").addEventListener("click", () => {
        document.getElementById("routeAnalyticsPanel").classList.add("hidden");
    });
}

function showView(viewName) {
    currentView = viewName;

    document.querySelectorAll(".view").forEach(view => view.classList.remove("active"));
    document.getElementById(`${toCamelCase(viewName)}View`)?.classList.add("active");

    document.querySelectorAll(".nav-link").forEach(button => {
        button.classList.toggle("active", button.dataset.view === viewName);
    });

    const [title, subtitle] = viewText[viewName] || viewText.overview;
    pageTitle.textContent = title;
    pageSubtitle.textContent = subtitle;
    hideMessage();
    destroyCharts();

    if (viewName === "overview") {
        ensureLiveTrips();
        renderOverview();
    } else if (viewName === "live-trips") {
        ensureLiveTrips();
        renderLiveTripsTable();
    } else if (viewName === "routes") {
        ensureRoutes();
        renderRoutesTable();
    } else if (viewName === "analytics") {
        ensureRoutes();
        renderAnalytics();
    }

    setLocationHash(`#/${viewName}`);
}

function onLiveTripSearchInput(event) {
    clearTimeout(liveTripSearchDebounceTimer);

    const term = event.target.value.trim();

    liveTripSearchDebounceTimer = setTimeout(() => {
        liveTripSearchTerm = term;
        loadLiveTrips(false);
    }, SEARCH_DEBOUNCE_MS);
}

function buildLiveTripsUrl() {
    const params = new URLSearchParams();

    if (liveTripSearchTerm) {
        // Searching needs to reach beyond the normal display page, since a
        // matching trip can easily sit outside the newest 100 by timestamp.
        params.set("limit", String(LIVE_TRIPS_SEARCH_LIMIT));
        params.set("search", liveTripSearchTerm);
    } else {
        params.set("limit", String(LIVE_TRIPS_DISPLAY_LIMIT));
    }

    return `/api/live-trips?${params.toString()}`;
}

async function loadLiveTrips(showLoading = true) {
    if (isLoadingLiveTrips) {
        return;
    }

    isLoadingLiveTrips = true;
    refreshButton.disabled = true;
    setRefreshing(true);

    if (showLoading) {
        showMessage("Loading realtime feed...", false, false);
    }

    try {
        const response = await fetch(buildLiveTripsUrl());

        if (!response.ok) {
            throw new Error("Live trips request failed");
        }

        const data = await response.json();
        liveTrips = Array.isArray(data.trips) ? data.trips.map(normaliseLiveTrip) : [];
        liveTripsTotalCount = toNumber(data.total_count ?? data.count ?? liveTrips.length);
        liveTripsDelayedCount = toNumber(data.delayed_count);
        liveTripsSevereCount = toNumber(data.severe_count);
        liveTripsAverageDelay = toNullableNumber(data.average_delay_minutes);
        latestFeedTimestamp = toNullableNumber(data.latest_feed_timestamp);
        liveTripsLoaded = true;
        updateRefreshInfo();
        updateFeedStatus(data.feed_status || "Unavailable");
        hideMessage();
    } catch (error) {
        if (!liveTripsLoaded) {
            liveTrips = [];
            liveTripsTotalCount = 0;
        }
        updateFeedStatus("Unavailable");
        showMessage("Realtime feed unavailable.", true, true);
    } finally {
        isLoadingLiveTrips = false;
        refreshButton.disabled = false;
        setRefreshing(false);
        if (currentView === "overview") {
            renderOverview();
        } else if (currentView === "live-trips") {
            renderLiveTripsTable();
        }
    }
}

async function loadRoutes(showLoading = true) {
    isLoadingRoutes = true;
    refreshButton.disabled = true;
    setRefreshing(true);

    if (showLoading) {
        showMessage("Loading route analytics...", false, false);
    }

    try {
        const response = await fetch(ROUTES_API);

        if (!response.ok) {
            throw new Error("Routes request failed");
        }

        const data = await response.json();
        routes = Array.isArray(data.routes) ? data.routes.map(normaliseRoute) : [];
        routesLoaded = true;
        updateRefreshInfo();
        hideMessage();
    } catch (error) {
        routes = [];
        showMessage("Route analytics unavailable. Check Athena credentials or network access, then retry.", true, true);
    } finally {
        isLoadingRoutes = false;
        refreshButton.disabled = false;
        setRefreshing(false);
        if (currentView === "routes") {
            renderRoutesTable();
        } else if (currentView === "analytics") {
            renderAnalytics();
        }
    }
}

function ensureLiveTrips() {
    if (!liveTripsLoaded && !isLoadingLiveTrips) {
        loadLiveTrips();
    }
}

function ensureRoutes() {
    if (!routesLoaded && !isLoadingRoutes) {
        loadRoutes();
    }
}

function normaliseLiveTrip(trip) {
    return {
        tripId: trip.trip_id || "",
        routeId: trip.route_id || "",
        routeShortName: trip.route_short_name || trip.route_id || "Unknown",
        routeLongName: trip.route_long_name || "",
        destination: trip.destination || "",
        startTime: trip.start_time || "",
        startDate: trip.start_date || "",
        currentDelaySeconds: toNullableNumber(trip.current_delay_seconds),
        currentDelayMinutes: toNullableNumber(trip.current_delay_minutes),
        status: trip.status || "Unknown",
        realtimeStopUpdates: toNumber(trip.realtime_stop_updates),
        latestStopId: trip.latest_stop_id || "",
        latestStopName: trip.latest_stop_name || "",
        latestStopSequence: trip.latest_stop_sequence,
        timestamp: toNumber(trip.timestamp),
        ingestedAt: trip.ingested_at || ""
    };
}

function normaliseRoute(route) {
    const historicalAverage = toNumber(route.historical_avg_delay_minutes);
    const realtimeAverage = toNumber(route.realtime_avg_delay_minutes);

    return {
        routeId: route.route_id || "",
        routeShortName: route.route_short_name || route.route_id || "Unknown",
        routeLongName: route.route_long_name || "",
        historicalAverage,
        historicalMaximum: toNumber(route.historical_max_delay_minutes),
        realtimeAverage,
        realtimeMaximum: toNumber(route.realtime_max_delay_minutes),
        delayedTrips: toNumber(route.realtime_delayed_trips),
        difference: realtimeAverage - historicalAverage,
        status: getRouteStatus(realtimeAverage),
        searchText: [
            route.route_short_name || "",
            route.route_long_name || "",
            route.route_id || ""
        ].join(" ").toLowerCase()
    };
}

function renderOverview() {
    destroyCharts();

    if (isLoadingLiveTrips) {
        renderServiceList("mostDelayedServices", "Loading live services...");
        return;
    }

    updateOverviewCards();

    const delayedTrips = getMostDelayedTrips(5);
    const list = document.getElementById("mostDelayedServices");

    if (delayedTrips.length === 0) {
        renderServiceList("mostDelayedServices", "No live services are currently available.");
    } else {
        list.innerHTML = delayedTrips.map(trip => `
            <article class="service-item">
                <div>
                    <span class="route-pill">${escapeHtml(trip.routeShortName)}</span>
                    <strong>${escapeHtml(trip.destination || "Destination unavailable")}</strong>
                </div>
                <div class="service-delay">
                    <span>${formatLiveDelay(trip.currentDelayMinutes)}</span>
                    ${statusBadge(trip.status)}
                </div>
            </article>
        `).join("");
    }

    createBarChart("overviewDelayChart", "overviewDelay", {
        labels: delayedTrips.map(trip => chartServiceLabel(trip)),
        datasets: [{
            label: "Current Delay",
            data: delayedTrips.map(trip => trip.currentDelayMinutes || 0),
            backgroundColor: "#2563eb",
            borderRadius: 4,
            routeData: delayedTrips
        }]
    }, "Delay (minutes)", overviewTooltipLines);
}

function updateOverviewCards() {
    // These come straight from the API's live trip summary, which covers
    // every current live trip - not just whatever page happens to be
    // loaded in the browser.
    document.getElementById("liveServices").textContent = liveTripsTotalCount;
    document.getElementById("delayedServices").textContent = liveTripsDelayedCount;
    document.getElementById("severeServices").textContent = liveTripsSevereCount;
    document.getElementById("averageLiveDelay").textContent = liveTripsAverageDelay !== null
        ? formatLiveDelay(liveTripsAverageDelay)
        : "--";
}

function renderLiveTripsTable() {
    const tableBody = document.getElementById("liveTripsBody");

    if (isLoadingLiveTrips) {
        tableBody.innerHTML = emptyRow(8, "Loading live services...");
        return;
    }

    const visibleTrips = getFilteredLiveTrips();

    if (visibleTrips.length === 0) {
        tableBody.innerHTML = emptyRow(8, "No matching live services found.");
        return;
    }

    tableBody.innerHTML = visibleTrips.map(trip => `
        <tr>
            <td><span class="route-pill">${escapeHtml(trip.routeShortName)}</span></td>
            <td>${routeTextHtml(trip.routeLongName)}</td>
            <td>Destination: ${escapeHtml(trip.destination || "Unknown")}</td>
            <td>${formatServiceTime(trip.startTime)}</td>
            <td>${formatLiveDelay(trip.currentDelayMinutes)}</td>
            <td>${statusBadge(trip.status)}</td>
            <td>${formatLatestStop(trip)}</td>
            <td><button type="button" class="table-action" data-trip-id="${escapeAttribute(trip.tripId)}">View Journey</button></td>
        </tr>
    `).join("");

    tableBody.querySelectorAll(".table-action").forEach(button => {
        button.addEventListener("click", () => openTripDetails(button.dataset.tripId));
    });
}

function getFilteredLiveTrips() {
    // Text search already happened server-side (see buildLiveTripsUrl) so
    // that it can reach beyond whatever page of trips is loaded. Only the
    // status filter is applied here, on top of whatever was returned.
    const selectedStatus = document.getElementById("liveTripStatus").value;

    return liveTrips.filter(trip => selectedStatus === "all" || trip.status === selectedStatus);
}

async function openTripDetails(tripId) {
    // Re-entrant calls happen because setLocationHash() below triggers a
    // hashchange event, which calls applyRoute() -> openTripDetails() again
    // for the same trip. Detecting that here avoids firing a second fetch
    // for a trip that's already open or already loading.
    const isSameTripAlreadyOpen = currentView === "trip-details" && selectedTripId === tripId;

    selectedTripId = tripId;
    currentView = "trip-details";

    if (isSameTripAlreadyOpen) {
        setLocationHash(`#/trips/${encodeURIComponent(tripId)}`);
        return;
    }

    // A genuinely different trip is being opened - clear out the previous
    // trip's map immediately so it's never shown as if it belongs to the
    // new one, then show a loading state until the new data arrives.
    clearJourneyMapLayers();
    showJourneyMapLoading();
    showTripDetailsShell();
    setLocationHash(`#/trips/${encodeURIComponent(tripId)}`);

    await loadTripDetails(tripId);
}

function showTripDetailsShell() {
    document.querySelectorAll(".view").forEach(view => view.classList.remove("active"));
    document.getElementById("tripDetailsView").classList.add("active");
    document.querySelectorAll(".nav-link").forEach(button => button.classList.remove("active"));
    pageTitle.textContent = "Trip Details";
    pageSubtitle.textContent = "Scheduled journey with available realtime stop updates";
}

async function loadTripDetails(tripId, showLoading = true) {
    // The periodic same-trip refresh must not stack requests. Opening a
    // trip (showLoading = true, from openTripDetails) always proceeds -
    // the request token below makes sure that if the user switches trips
    // again before this resolves, the stale response is simply ignored
    // instead of overwriting the newer trip.
    if (!showLoading && isLoadingTripDetails) {
        return;
    }

    const requestToken = ++tripDetailsRequestToken;
    isLoadingTripDetails = true;
    setRefreshing(true);

    if (showLoading) {
        showMessage("Loading journey information...", false, false);
        clearTripDetails();
    }

    try {
        const response = await fetch(`/api/trips/${encodeURIComponent(tripId)}`);

        if (!response.ok) {
            throw new Error("Trip details request failed");
        }

        const trip = await response.json();

        if (requestToken !== tripDetailsRequestToken) {
            return;
        }

        updateRefreshInfo(trip.realtime ? toNullableNumber(trip.realtime.timestamp) : null);
        hideMessage();
        renderTripDetails(trip);
    } catch (error) {
        if (requestToken !== tripDetailsRequestToken) {
            return;
        }

        showMessage("Trip details unavailable.", true, true);
        renderTripDetailsUnavailable();
    } finally {
        if (requestToken === tripDetailsRequestToken) {
            isLoadingTripDetails = false;
            setRefreshing(false);
        }
    }
}

function renderTripDetails(trip) {
    const firstStop = trip.stops && trip.stops.length ? trip.stops[0] : null;
    const lastStop = trip.stops && trip.stops.length ? trip.stops[trip.stops.length - 1] : null;
    const latestRealtimeStop = getLatestRealtimeStop(trip);

    document.getElementById("tripTitle").textContent = `${trip.route_short_name || trip.route_id} to ${trip.destination || "Unknown"}`;
    document.getElementById("tripSubtitle").textContent = trip.route_long_name || "Route name unavailable";
    document.getElementById("tripIdValue").textContent = trip.trip_id;
    document.getElementById("tripStopCount").textContent = trip.stop_count;
    document.getElementById("tripCurrentDelay").textContent = trip.realtime
        ? formatLiveDelay(toNullableNumber(trip.realtime.current_delay_minutes))
        : "Unknown";
    document.getElementById("tripLatestRealtimeStop").textContent = latestRealtimeStop
        ? latestRealtimeStop.stopName
        : "--";
    document.getElementById("tripStartStop").textContent = firstStop ? firstStop.stop_name : "--";
    document.getElementById("tripEndStop").textContent = lastStop ? lastStop.stop_name : "--";

    if (trip.realtime) {
        document.getElementById("tripStatusBadge").innerHTML = statusBadge(trip.realtime.status);
    } else {
        document.getElementById("tripStatusBadge").innerHTML = statusBadge("Unknown");
    }

    renderStopTimeline(trip);
    renderJourneyMap(trip);
}

function renderStopTimeline(trip) {
    const timeline = document.getElementById("stopTimeline");
    const realtimeUpdates = buildRealtimeStopLookup(trip.realtime);

    if (!trip.stops || trip.stops.length === 0) {
        timeline.innerHTML = '<div class="empty-card">No stop information is available for this journey.</div>';
        return;
    }

    timeline.innerHTML = trip.stops.map(stop => {
        const realtime = realtimeUpdates.get(stop.stop_id) || realtimeUpdates.get(String(stop.stop_sequence));
        const delayText = realtime ? formatStopDelay(realtime) : "";

        return `
            <article class="timeline-stop ${realtime ? "has-realtime" : ""}">
                <div class="stop-sequence">${stop.stop_sequence}</div>
                <div>
                    <strong>${escapeHtml(stop.stop_name || "Unnamed stop")}</strong>
                    <p>Scheduled: ${formatServiceTime(stop.arrival_time)}</p>
                    ${delayText ? `<p class="realtime-note">Realtime delay: ${delayText}</p>` : ""}
                </div>
            </article>
        `;
    }).join("");
}

function renderJourneyMap(trip) {
    const mapElement = document.getElementById("journeyMap");

    if (typeof L === "undefined") {
        hideJourneyMapLoading();
        mapElement.innerHTML = '<div class="empty-card">Map library could not be loaded.</div>';
        return;
    }

    if (!map) {
        map = L.map("journeyMap");
        L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
            maxZoom: 18,
            attribution: "OpenStreetMap"
        }).addTo(map);
    }

    const stopPoints = getStopPoints(trip.stops || []);
    const shapePoints = getShapeLatLngs(trip.shape_points || []);
    const pathPoints = shapePoints.length > 0 ? shapePoints : stopPoints;

    if (pathPoints.length === 0) {
        clearJourneyMapLayers();
        hideJourneyMapLoading();
        mapElement.innerHTML = '<div class="empty-card">No map coordinates are available for this journey.</div>';
        return;
    }

    // Only redraw the scheduled route/stops and re-fit the view when this
    // is actually a different trip to the one currently on the map. On a
    // routine 30s refresh of the same trip, the schedule hasn't changed,
    // so only the vehicle marker (handled in renderJourneyVehicle) needs
    // to move - this is what keeps the user's zoom/pan untouched.
    const isNewTrip = journeyMapTripId !== trip.trip_id;
    journeyMapTripId = trip.trip_id;

    if (isNewTrip) {
        if (journeyRouteLayer) {
            journeyRouteLayer.remove();
        }

        journeyRouteLayer = L.polyline(pathPoints, {
            color: "#2563eb",
            weight: 4,
            opacity: 0.85
        }).addTo(map);
    }

    renderJourneyStops(trip);
    renderJourneyVehicle(trip);

    if (isNewTrip) {
        const boundsPoints = journeyVehicleMarker
            ? [...pathPoints, journeyVehicleMarker.getLatLng()]
            : pathPoints;
        map.fitBounds(L.latLngBounds(boundsPoints), { padding: [28, 28] });
    }

    hideJourneyMapLoading();
    setTimeout(() => map.invalidateSize(), 100);
}

function renderJourneyStops(trip) {
    // The highlighted "latest realtime stop" can change between refreshes
    // even though the stop locations themselves don't, so this layer is
    // simply rebuilt each time - it's cheap and doesn't touch the route
    // polyline or the vehicle marker.
    if (journeyStopsLayer) {
        journeyStopsLayer.remove();
    }

    journeyStopsLayer = L.layerGroup();

    const latestRealtimeStop = getLatestRealtimeStop(trip);

    for (const stop of trip.stops || []) {
        if (stop.stop_lat === null || stop.stop_lon === null) {
            continue;
        }

        const realtime = latestRealtimeStop && latestRealtimeStop.stopSequence === stop.stop_sequence
            ? latestRealtimeStop.update
            : null;
        const isLatestRealtimeStop = Boolean(realtime);
        const delayText = realtime ? `<br>Delay: ${formatStopDelay(realtime)}` : "";
        const popupTitle = isLatestRealtimeStop ? "Latest Realtime Update<br>" : "";

        const marker = L.circleMarker([stop.stop_lat, stop.stop_lon], {
            radius: isLatestRealtimeStop ? 9 : 5,
            color: isLatestRealtimeStop ? "#9a3412" : "#1d4ed8",
            fillColor: isLatestRealtimeStop ? "#f97316" : "#ffffff",
            fillOpacity: 1,
            weight: isLatestRealtimeStop ? 3 : 2
        }).bindPopup(`${popupTitle}Stop: ${escapeHtml(stop.stop_name)}<br>Sequence: ${stop.stop_sequence}${delayText}`);

        journeyStopsLayer.addLayer(marker);
    }

    journeyStopsLayer.addTo(map);
}

function renderJourneyVehicle(trip) {
    const vehicle = trip.realtime ? trip.realtime.vehicle : null;

    updateJourneyMapNote(vehicle);

    const hasFreshCoordinates = vehicle
        && vehicle.latitude !== null && vehicle.latitude !== undefined
        && vehicle.longitude !== null && vehicle.longitude !== undefined;

    if (!hasFreshCoordinates) {
        // The backend already only sends a vehicle block when the position
        // is genuine and fresh, so vehicle: null here means "no marker" -
        // never fall back to a scheduled stop coordinate.
        if (journeyVehicleMarker) {
            journeyVehicleMarker.remove();
            journeyVehicleMarker = null;
        }

        return;
    }

    const vehiclePoint = [vehicle.latitude, vehicle.longitude];
    const popupContent = `
        Live Vehicle<br>
        Route: ${escapeHtml(trip.route_short_name || trip.route_id || "Unknown")}<br>
        Destination: ${escapeHtml(trip.destination || "Unknown")}<br>
        Delay: ${formatLiveDelay(toNullableNumber(trip.realtime.current_delay_minutes))}<br>
        Last update: ${formatTimestamp(vehicle.timestamp)}
    `;

    if (journeyVehicleMarker) {
        // Move the existing marker instead of recreating it - this is what
        // makes it animate to its new spot rather than flashing away and
        // reappearing.
        journeyVehicleMarker.setLatLng(vehiclePoint);
        journeyVehicleMarker.setPopupContent(popupContent);
    } else {
        journeyVehicleMarker = L.circleMarker(vehiclePoint, {
            radius: 10,
            color: "#4c1d95",
            fillColor: "#7c3aed",
            fillOpacity: 1,
            weight: 3
        }).bindPopup(popupContent).addTo(map);
    }
}

function updateJourneyMapNote(vehicle) {
    const note = document.getElementById("journeyMapNote");

    if (!note) {
        return;
    }

    if (vehicle) {
        note.textContent = `Live vehicle position from the realtime feed. Last update: ${formatTimestamp(vehicle.timestamp)}`;
    } else {
        note.textContent = "Live vehicle position unavailable from the current realtime feed. The highlighted stop shows the latest known realtime stop update instead.";
    }
}

function renderRoutesTable() {
    const tableBody = document.getElementById("routesBody");

    if (isLoadingRoutes) {
        tableBody.innerHTML = emptyRow(8, "Loading routes...");
        return;
    }

    const visibleRoutes = getFilteredRoutes();

    if (visibleRoutes.length === 0) {
        tableBody.innerHTML = emptyRow(8, "No routes match your search.");
        return;
    }

    tableBody.innerHTML = visibleRoutes.map(route => `
        <tr>
            <td>${routeLabelHtml(route)}</td>
            <td>${formatMinutes(route.historicalAverage)}</td>
            <td>${formatMinutes(route.realtimeAverage)}</td>
            <td>${formatMinutes(route.historicalMaximum)}</td>
            <td>${formatMinutes(route.realtimeMaximum)}</td>
            <td>${Math.round(route.delayedTrips)}</td>
            <td>${statusBadge(route.status)}</td>
            <td><button type="button" class="table-action" data-route-id="${escapeAttribute(route.routeId)}">View Details</button></td>
        </tr>
    `).join("");

    tableBody.querySelectorAll(".table-action").forEach(button => {
        button.addEventListener("click", () => showRouteAnalytics(button.dataset.routeId));
    });
}

function getFilteredRoutes() {
    const searchTerm = document.getElementById("routeSearch").value.trim().toLowerCase();
    const selectedStatus = document.getElementById("routeStatusFilter").value;
    const sortValue = document.getElementById("routeSort").value;

    const filtered = routes.filter(route => {
        const matchesSearch = route.searchText.includes(searchTerm);
        const matchesStatus = selectedStatus === "all" || route.status === selectedStatus;
        return matchesSearch && matchesStatus;
    });

    return sortRoutes(filtered, sortValue);
}

function showRouteAnalytics(routeId) {
    const route = routes.find(item => item.routeId === routeId);

    if (!route) {
        return;
    }

    const panel = document.getElementById("routeAnalyticsPanel");
    panel.classList.remove("hidden");
    document.getElementById("routePanelTitle").textContent = route.routeShortName;
    document.getElementById("routePanelSubtitle").textContent = route.routeLongName || "Selected route delay summary";
    document.getElementById("selectedHistoricalAverage").textContent = formatMinutes(route.historicalAverage);
    document.getElementById("selectedRealtimeAverage").textContent = formatMinutes(route.realtimeAverage);
    document.getElementById("selectedHistoricalMaximum").textContent = formatMinutes(route.historicalMaximum);
    document.getElementById("selectedRealtimeMaximum").textContent = formatMinutes(route.realtimeMaximum);
    document.getElementById("selectedDelayedTrips").textContent = Math.round(route.delayedTrips);
    document.getElementById("selectedRouteStatus").innerHTML = statusBadge(route.status);
    document.getElementById("selectedRouteDifference").innerHTML = formatSignedMinutes(route.difference);
    panel.scrollIntoView({ behavior: "smooth", block: "start" });
}

function renderAnalytics() {
    destroyCharts();

    if (isLoadingRoutes) {
        document.getElementById("topDelayedRoutesBody").innerHTML = emptyRow(4, "Loading analytics...");
        return;
    }

    const topRoutes = [...routes]
        .sort((a, b) => b.realtimeAverage - a.realtimeAverage)
        .slice(0, 10);

    if (topRoutes.length === 0) {
        document.getElementById("topDelayedRoutesBody").innerHTML = emptyRow(4, "No route analytics are available.");
        return;
    }

    createBarChart("realtimeRouteChart", "realtimeRoute", {
        labels: topRoutes.map(route => route.routeShortName),
        datasets: [{
            label: "Realtime Average Delay",
            data: topRoutes.map(route => route.realtimeAverage),
            backgroundColor: "#2563eb",
            borderRadius: 4,
            routeData: topRoutes
        }]
    }, "Delay (minutes)", routeTooltipLines);

    createBarChart("comparisonRouteChart", "comparisonRoute", {
        labels: topRoutes.map(route => route.routeShortName),
        datasets: [
            {
                label: "Historical Average",
                data: topRoutes.map(route => route.historicalAverage),
                backgroundColor: "#64748b",
                borderRadius: 4,
                routeData: topRoutes
            },
            {
                label: "Realtime Average",
                data: topRoutes.map(route => route.realtimeAverage),
                backgroundColor: "#2563eb",
                borderRadius: 4,
                routeData: topRoutes
            }
        ]
    }, "Delay (minutes)", routeTooltipLines);

    document.getElementById("topDelayedRoutesBody").innerHTML = topRoutes.map(route => `
        <tr>
            <td>${routeLabelHtml(route)}</td>
            <td>${formatMinutes(route.realtimeAverage)}</td>
            <td>${formatMinutes(route.historicalAverage)}</td>
            <td>${formatSignedMinutes(route.difference)}</td>
        </tr>
    `).join("");
}

function getMostDelayedTrips(count) {
    return liveTrips
        .filter(trip => trip.currentDelayMinutes !== null)
        .sort((a, b) => b.currentDelayMinutes - a.currentDelayMinutes)
        .slice(0, count);
}

function buildRealtimeStopLookup(realtime) {
    const updates = new Map();

    if (!realtime || !Array.isArray(realtime.stop_updates)) {
        return updates;
    }

    for (const update of realtime.stop_updates) {
        if (update.stop_id) {
            updates.set(update.stop_id, update);
        }
        updates.set(String(update.stop_sequence), update);
    }

    return updates;
}

function getLatestRealtimeStop(trip) {
    if (!trip.realtime) {
        return null;
    }

    const latestStopId = trip.realtime.latest_stop_id || "";
    const latestStopSequence = toNullableNumber(trip.realtime.latest_stop_sequence);
    const updates = Array.isArray(trip.realtime.stop_updates) ? trip.realtime.stop_updates : [];
    const matchedUpdate = updates.find(update => {
        if (latestStopId && update.stop_id === latestStopId) {
            return true;
        }

        return latestStopSequence !== null && toNullableNumber(update.stop_sequence) === latestStopSequence;
    });
    const matchedStop = (trip.stops || []).find(stop => {
        if (latestStopId && stop.stop_id === latestStopId) {
            return true;
        }

        return latestStopSequence !== null && toNullableNumber(stop.stop_sequence) === latestStopSequence;
    });

    if (!matchedUpdate && !matchedStop) {
        return null;
    }

    return {
        stopId: latestStopId,
        stopName: (matchedUpdate && matchedUpdate.stop_name) || (matchedStop && matchedStop.stop_name) || "Stop name unavailable",
        stopSequence: latestStopSequence,
        update: matchedUpdate || {}
    };
}

function getStopPoints(stops) {
    return stops
        .filter(stop => stop.stop_lat !== null && stop.stop_lon !== null)
        .map(stop => [stop.stop_lat, stop.stop_lon]);
}

function getShapeLatLngs(points) {
    return points
        .filter(point => point.lat !== null && point.lon !== null)
        .map(point => [point.lat, point.lon]);
}

function clearTripDetails() {
    document.getElementById("tripTitle").textContent = "Journey";
    document.getElementById("tripSubtitle").textContent = "Loading journey information...";
    document.getElementById("tripIdValue").textContent = "--";
    document.getElementById("tripStopCount").textContent = "--";
    document.getElementById("tripCurrentDelay").textContent = "--";
    document.getElementById("tripLatestRealtimeStop").textContent = "--";
    document.getElementById("tripStartStop").textContent = "--";
    document.getElementById("tripEndStop").textContent = "--";
    document.getElementById("tripStatusBadge").innerHTML = "";
    document.getElementById("stopTimeline").innerHTML = '<div class="empty-card">Loading journey...</div>';
}

function renderTripDetailsUnavailable() {
    clearTripDetails();
    clearJourneyMapLayers();
    hideJourneyMapLoading();
    document.getElementById("tripTitle").textContent = "Trip details unavailable";
    document.getElementById("tripSubtitle").textContent = "The selected service could not be loaded.";
    document.getElementById("stopTimeline").innerHTML = `
        <div class="empty-card">
            <p>Trip details unavailable.</p>
            <button type="button" class="secondary-button" id="tripErrorBackButton">Back to Live Trips</button>
        </div>
    `;
    document.getElementById("tripErrorBackButton").addEventListener("click", () => showView("live-trips"));
}

function clearJourneyMapLayers() {
    if (journeyRouteLayer) {
        journeyRouteLayer.remove();
        journeyRouteLayer = null;
    }

    if (journeyStopsLayer) {
        journeyStopsLayer.remove();
        journeyStopsLayer = null;
    }

    if (journeyVehicleMarker) {
        journeyVehicleMarker.remove();
        journeyVehicleMarker = null;
    }

    journeyMapTripId = null;
    updateJourneyMapNote(null);
}

function showJourneyMapLoading() {
    document.getElementById("journeyMapLoading")?.classList.remove("hidden");
}

function hideJourneyMapLoading() {
    document.getElementById("journeyMapLoading")?.classList.add("hidden");
}

function sortRoutes(routeList, sortValue) {
    const sorted = [...routeList];

    if (sortValue === "realtime-asc") {
        sorted.sort((a, b) => a.realtimeAverage - b.realtimeAverage);
    } else if (sortValue === "historical-desc") {
        sorted.sort((a, b) => b.historicalAverage - a.historicalAverage);
    } else if (sortValue === "route-asc") {
        sorted.sort((a, b) => a.routeShortName.localeCompare(b.routeShortName));
    } else {
        sorted.sort((a, b) => b.realtimeAverage - a.realtimeAverage);
    }

    return sorted;
}

function getRouteStatus(delayMinutes) {
    if (delayMinutes <= 5) {
        return "On Time";
    }

    if (delayMinutes <= 15) {
        return "Delayed";
    }

    return "Severe Delay";
}

function createBarChart(canvasId, chartKey, data, yAxisTitle, tooltipLines) {
    destroyChart(chartKey);

    const canvas = document.getElementById(canvasId);
    if (!canvas || data.labels.length === 0 || typeof Chart === "undefined") {
        return;
    }

    charts[chartKey] = new Chart(canvas, {
        type: "bar",
        data,
        options: {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { position: "bottom" },
                tooltip: {
                    callbacks: {
                        label: context => {
                            if (typeof tooltipLines === "function") {
                                return tooltipLines(context);
                            }

                            return `${context.dataset.label}: ${formatMinutes(context.parsed.y)}`;
                        }
                    }
                }
            },
            scales: {
                y: {
                    beginAtZero: true,
                    title: {
                        display: true,
                        text: yAxisTitle
                    }
                }
            }
        }
    });
}

function destroyChart(chartKey) {
    if (charts[chartKey]) {
        charts[chartKey].destroy();
        delete charts[chartKey];
    }
}

function destroyCharts() {
    for (const chartKey in charts) {
        destroyChart(chartKey);
    }
}

function updateRefreshInfo(feedTimestamp) {
    lastDashboardRefresh = new Date();
    lastUpdated.textContent = `Dashboard refreshed: ${lastDashboardRefresh.toLocaleTimeString()}`;

    const timestamp = feedTimestamp !== undefined ? feedTimestamp : latestFeedTimestamp;
    latestFeedEvent.textContent = timestamp
        ? `Latest feed event: ${formatTimestamp(timestamp)}`
        : "Latest feed event: --";
}

function updateFeedStatus(statusText) {
    feedStatusText.textContent = `Realtime Feed: ${statusText}`;
    feedStatusIndicator.classList.toggle("error", statusText === "Unavailable");
    feedStatusIndicator.classList.toggle("stale", statusText === "Stale");
}

function setRefreshing(isRefreshing) {
    feedStatusIndicator.classList.toggle("refreshing", isRefreshing);
}

function renderServiceList(elementId, message) {
    document.getElementById(elementId).innerHTML = `<div class="empty-card">${message}</div>`;
}

function routeTextHtml(text) {
    return `<span class="route-name">${escapeHtml(text || "Route name unavailable")}</span>`;
}

function routeLabelHtml(route) {
    return `
        <div class="route-label">
            <span class="route-short-name">${escapeHtml(route.routeShortName)}</span>
            <span class="route-long-name">${escapeHtml(route.routeLongName || "Route name unavailable")}</span>
        </div>
    `;
}

function chartServiceLabel(trip) {
    const destination = shortenText(trip.destination || "Unknown", 18);
    return [trip.routeShortName, destination];
}

function overviewTooltipLines(context) {
    const trip = context.dataset.routeData[context.dataIndex];

    return [
        `Route: ${trip.routeShortName}`,
        `Destination: ${trip.destination || "Unknown"}`,
        `Current Delay: ${formatLiveDelay(trip.currentDelayMinutes)}`,
        `Status: ${trip.status}`
    ];
}

function routeTooltipLines(context) {
    const route = context.dataset.routeData[context.dataIndex];

    return [
        `Route: ${route.routeShortName}`,
        route.routeLongName || "Route name unavailable",
        `${context.dataset.label}: ${formatMinutes(context.parsed.y)}`
    ];
}

function formatLatestStop(trip) {
    if (trip.latestStopSequence === null || trip.latestStopSequence === undefined || trip.latestStopSequence === "") {
        return "No realtime updates";
    }

    if (trip.latestStopName) {
        return `
            <span>${escapeHtml(trip.latestStopName)}</span>
            <span class="route-long-name">Stop ${escapeHtml(String(trip.latestStopSequence))}</span>
        `;
    }

    return `Latest update: Stop ${trip.latestStopSequence}`;
}

function formatLiveDelay(value) {
    if (value === null) {
        return "Unknown";
    }

    if (value === 0) {
        return "On time";
    }

    if (value < 0) {
        return `${formatNumber(Math.abs(value))} min early`;
    }

    return `+${formatNumber(value)} min`;
}

function formatStopDelay(update) {
    const delaySeconds = update.departure_delay ?? update.arrival_delay;
    const delayMinutes = toNullableNumber(delaySeconds) === null ? null : toNullableNumber(delaySeconds) / 60;

    return formatLiveDelay(delayMinutes);
}

function formatSignedMinutes(value) {
    const className = value >= 0 ? "up" : "down";
    return `<span class="difference ${className}">${formatLiveDelay(value)}</span>`;
}

function formatMinutes(value) {
    return `${formatNumber(value)} min`;
}

function formatNumber(value) {
    if (Math.abs(value - Math.round(value)) < 0.05) {
        return String(Math.round(value));
    }

    return value.toFixed(1);
}

function formatServiceTime(value) {
    if (!value || typeof value !== "string") {
        return "--";
    }

    const parts = value.split(":");
    if (parts.length >= 2) {
        return `${parts[0]}:${parts[1]}`;
    }

    return value;
}

function formatTimestamp(timestamp) {
    const date = new Date(timestamp * 1000);

    if (Number.isNaN(date.getTime())) {
        return "--";
    }

    return date.toLocaleString();
}

function shortenText(value, maxLength) {
    if (!value || value.length <= maxLength) {
        return value;
    }

    return `${value.slice(0, maxLength - 3)}...`;
}

function statusBadge(status) {
    return `<span class="status-badge ${getStatusClass(status)}">${escapeHtml(status || "Unknown")}</span>`;
}

function getStatusClass(status) {
    if (status === "Early") {
        return "status-early";
    }

    if (status === "On Time") {
        return "status-on-time";
    }

    if (status === "Minor Delay") {
        return "status-minor-delay";
    }

    if (status === "Delayed") {
        return "status-delayed";
    }

    if (status === "Severe Delay") {
        return "status-severe-delay";
    }

    return "status-unknown";
}

function toNumber(value) {
    const numberValue = Number(value);
    return Number.isFinite(numberValue) ? numberValue : 0;
}

function toNullableNumber(value) {
    const numberValue = Number(value);
    return Number.isFinite(numberValue) ? numberValue : null;
}

function showMessage(message, isError, showRetry) {
    messageText.textContent = message;
    messagePanel.classList.add("visible");
    messagePanel.classList.toggle("error", isError);
    retryButton.classList.toggle("hidden", !showRetry);
}

function hideMessage() {
    messagePanel.classList.remove("visible", "error");
    retryButton.classList.add("hidden");
}

function emptyRow(colspan, message) {
    return `<tr><td colspan="${colspan}">${message}</td></tr>`;
}

function toCamelCase(value) {
    return value.replace(/-([a-z])/g, (_, letter) => letter.toUpperCase());
}

function escapeHtml(value) {
    const div = document.createElement("div");
    div.textContent = value ?? "";
    return div.innerHTML;
}

function escapeAttribute(value) {
    return escapeHtml(value).replace(/"/g, "&quot;");
}
