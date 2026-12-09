package org.epos.backoffice.api.util;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.epos.eposdatamodel.Mapping;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.UUID;
import java.util.Set;
import java.util.HashSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Optional contract test against the local development Gateway. */
@EnabledIfEnvironmentVariable(named = "MIGRATION_GATEWAY_TOKEN", matches = ".+")
class MigrationGatewayIntegrationTest {
    private final HttpClient client = HttpClient.newHttpClient();
    private final String base = System.getenv().getOrDefault("MIGRATION_GATEWAY_URL", "http://localhost:33000/v1");

    private HttpResponse<String> request(String method, String path, JsonObject body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path))
                .header("Authorization", "Bearer " + System.getenv("MIGRATION_GATEWAY_TOKEN"));
        if (body == null) request.GET();
        else request.header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body.toString()));
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private Mapping mapping(String name, String value, String... choices) {
        Mapping result = new Mapping();
        result.setVariable(name);
        result.setDefaultValue(value);
        result.setParamValue(List.of(choices));
        return result;
    }

    @Test
    void createsMixedGeographicDatasetFromMigratedConfigurations() throws Exception {
        HttpResponse<String> concepts = request("GET", "/concepts", null);
        assertEquals(200, concepts.statusCode());
        String concept = null;
        for (var item : JsonParser.parseString(concepts.body()).getAsJsonArray()) {
            JsonObject object = item.getAsJsonObject();
            if ("DATA".equalsIgnoreCase(object.get("name").getAsString())) concept = object.get("id").getAsString();
        }
        assertNotNull(concept);
        JsonObject group = new JsonObject();
        group.addProperty("name", "migration-ogc-" + UUID.randomUUID());
        group.addProperty("concept_id", concept);
        HttpResponse<String> createdGroup = request("POST", "/groups", group);
        assertEquals(201, createdGroup.statusCode(), createdGroup.body());
        String groupId = JsonParser.parseString(createdGroup.body()).getAsJsonObject().get("id").getAsString();

        JsonArray distributions = new JsonArray();
        addDistribution(distributions, "WMS", MigrationExecution.buildOgcService("WMS",
                "https://provider.invalid/ows{?service,request,layers}&bbox={south,west,north,east}",
                List.of(mapping("service", "WMS"), mapping("layers", "faults"), mapping("styles", null, ""))));
        addDistribution(distributions, "WMTS", MigrationExecution.buildOgcService("WMTS",
                "https://provider.invalid/wmts{?service,request,layer,tilematrixset}",
                List.of(mapping("service", "WMTS"), mapping("layer", "imagery"))));
        addDistribution(distributions, "WFS", MigrationExecution.buildOgcService("WFS",
                "https://provider.invalid/ows{?outputFormat}&service=WFS&version=2.0.0&request=GetFeature&typeNames=ns:features&filter=bbox({minx},{maxx})",
                List.of(mapping("outputFormat", "json", "json", "csv"))));
        addDistribution(distributions, "HTTP", JsonParser.parseString("""
                {"type":"HTTP","template_url":"https://provider.invalid/api?fixed=1","method":"GET","format":"application/json",
                 "parameters":[{"name":"start","label":"Start","kind":"STRING","location":"QUERY","role":"START_DATE","pattern":"YYYYMMDD","default":["19821001"],"position":0,"required":false,"read_only":false,"multiple_values":false,"explode":false}]}
                """).getAsJsonObject());
        JsonObject metadata = new JsonObject();
        metadata.addProperty("title", "Migration OGC integration " + UUID.randomUUID());
        metadata.addProperty("description", "Migration OGC contract test");
        metadata.add("distributions", distributions);
        JsonObject payload = new JsonObject();
        payload.addProperty("resource_type", "dataset");
        payload.add("metadata", metadata);
        MigrationExecution.normalizeDraftParameters(payload);
        HttpResponse<String> created = request("POST", "/groups/" + groupId + "/resources", payload);
        assertEquals(201, created.statusCode(), created.body());
        String id = JsonParser.parseString(created.body()).getAsJsonObject().get("id").getAsString();
        HttpResponse<String> versions = request("GET", "/resources/dataset/" + id + "/versions", null);
        assertEquals(200, versions.statusCode(), versions.body());
        String version = JsonParser.parseString(versions.body()).getAsJsonArray().get(0).getAsJsonObject().get("id").getAsString();
        HttpResponse<String> detail = request("GET", "/resources/dataset/" + id + "/versions/" + version, null);
        assertEquals(200, detail.statusCode(), detail.body());
        JsonArray stored = JsonParser.parseString(detail.body()).getAsJsonObject().getAsJsonObject("metadata").getAsJsonArray("distributions");
        Set<String> types = new HashSet<>();
        for (var distribution : stored) types.add(distribution.getAsJsonObject().getAsJsonObject("web_service").get("type").getAsString());
        assertEquals(Set.of("WMS", "WMTS", "WFS", "HTTP"), types);
    }

    private void addDistribution(JsonArray distributions, String type, JsonObject service) {
        JsonObject distribution = new JsonObject();
        distribution.addProperty("title", type);
        distribution.addProperty("description", "Synthetic " + type);
        distribution.addProperty("type", "WEB_SERVICE");
        distribution.add("web_service", service);
        distributions.add(distribution);
    }
}
