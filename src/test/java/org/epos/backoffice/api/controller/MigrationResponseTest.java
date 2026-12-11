package org.epos.backoffice.api.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class MigrationResponseTest {
    @Test
    void separatesPayloadAndDebug() {
        MigrationController controller = new MigrationController(new ObjectMapper(), mock(HttpServletRequest.class));
        var response = controller.migrationResponse("id", "Dataset", () -> {
            JsonObject payload = new JsonObject();
            payload.addProperty("resource_type", "dataset");
            return payload;
        });
        assertEquals(HttpStatus.OK, response.getStatusCode());
        JsonObject body = JsonParser.parseString(response.getBody()).getAsJsonObject();
        assertEquals("dataset", body.getAsJsonObject("payload").get("resource_type").getAsString());
        assertEquals("id", body.getAsJsonObject("debug").get("instanceid").getAsString());
        assertTrue(body.getAsJsonObject("debug").getAsJsonArray("events").isEmpty());
    }

    @Test
    void includesErrorInDebugAndKeepsFailureStatus() {
        MigrationController controller = new MigrationController(new ObjectMapper(), mock(HttpServletRequest.class));
        var response = controller.migrationResponse("id", "Dataset", () -> { throw new IllegalArgumentException("bad mapping"); });
        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        JsonObject body = JsonParser.parseString(response.getBody()).getAsJsonObject();
        assertTrue(body.get("payload").isJsonNull());
        assertEquals("bad mapping", body.getAsJsonObject("debug").get("error").getAsString());
    }

    @Test
    void normalizesExportUrlsAndTemplatesWithoutChangingIdentifiers() {
        MigrationController controller = new MigrationController(new ObjectMapper(), mock(HttpServletRequest.class));
        var response = controller.migrationResponse("id", "Dataset", () -> JsonParser.parseString("""
                {"resource_type":"dataset","metadata":{
                  "description":"See http://example.test/description",
                  "uid":"http://example.test/id",
                  "property":"http://schema.test/property",
                  "persistent_identifiers":[{"type":"URL","value":"http://example.test/pid","url":"http://example.test/identifier"}],
                  "quality_annotation":"HTTP://example.test/quality",
                  "data_source":["http://example.test/source","https://example.test/safe"],
                  "download_url":"http://example.test/download",
                  "repository":"http://example.test/repo",
                  "homepage":"http://example.test/home",
                  "links":["http://example.test/other","not a URL"],
                  "distributions":[{"license":"http://example.test/license","web_service":{
                    "template_url":"http://example.test/api?next=http://example.test/next",
                    "documentation_uri":"http://example.test/docs",
                    "parameters":[{"template":"prefix http://example.test/{part}","name":"http://example.test/semantic-name"}]
                  }}]
                }}
                """).getAsJsonObject());
        assertEquals(HttpStatus.OK, response.getStatusCode());
        JsonObject body = JsonParser.parseString(response.getBody()).getAsJsonObject();
        JsonObject metadata = body.getAsJsonObject("payload").getAsJsonObject("metadata");
        assertEquals("http://example.test/id", metadata.get("uid").getAsString());
        assertEquals("http://schema.test/property", metadata.get("property").getAsString());
        assertEquals("See http://example.test/description", metadata.get("description").getAsString());
        JsonObject identifier = metadata.getAsJsonArray("persistent_identifiers").get(0).getAsJsonObject();
        assertEquals("http://example.test/pid", identifier.get("value").getAsString());
        assertEquals("http://example.test/identifier", identifier.get("url").getAsString());
        assertEquals("https://example.test/quality", metadata.get("quality_annotation").getAsString());
        assertEquals("https://example.test/source", metadata.getAsJsonArray("data_source").get(0).getAsString());
        assertEquals("https://example.test/download", metadata.get("download_url").getAsString());
        assertEquals("https://example.test/repo", metadata.get("repository").getAsString());
        assertEquals("https://example.test/home", metadata.get("homepage").getAsString());
        assertEquals("https://example.test/other", metadata.getAsJsonArray("links").get(0).getAsString());
        assertEquals("not a URL", metadata.getAsJsonArray("links").get(1).getAsString());
        JsonObject distribution = metadata.getAsJsonArray("distributions").get(0).getAsJsonObject();
        assertEquals("https://example.test/license", distribution.get("license").getAsString());
        JsonObject service = distribution.getAsJsonObject("web_service");
        assertEquals("https://example.test/api?next=https://example.test/next", service.get("template_url").getAsString());
        assertEquals("https://example.test/docs", service.get("documentation_uri").getAsString());
        JsonObject parameter = service.getAsJsonArray("parameters").get(0).getAsJsonObject();
        assertEquals("prefix https://example.test/{part}", parameter.get("template").getAsString());
        assertEquals("http://example.test/semantic-name", parameter.get("name").getAsString());
        JsonObject event = body.getAsJsonObject("debug").getAsJsonArray("events").get(0).getAsJsonObject();
        assertEquals("migration_urls_https", event.get("action").getAsString());
        assertEquals(10, event.get("changed_values").getAsInt());
        assertTrue(!event.toString().contains("example.test"));
    }

    @Test
    void leavesAlreadyHttpsPayloadUnchanged() {
        MigrationController controller = new MigrationController(new ObjectMapper(), mock(HttpServletRequest.class));
        var response = controller.migrationResponse("id", "SoftwareSourceCode", () -> JsonParser.parseString("""
                {"metadata":{"repository":"https://example.test/repo","identifiers":[{"value":"http://example.test/id"}]}}
                """).getAsJsonObject());
        JsonObject body = JsonParser.parseString(response.getBody()).getAsJsonObject();
        assertEquals("https://example.test/repo", body.getAsJsonObject("payload").getAsJsonObject("metadata").get("repository").getAsString());
        assertTrue(body.getAsJsonObject("debug").getAsJsonArray("events").isEmpty());
    }
}
