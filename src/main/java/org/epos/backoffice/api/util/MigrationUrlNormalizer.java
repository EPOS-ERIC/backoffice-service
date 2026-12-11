package org.epos.backoffice.api.util;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;

import java.net.URI;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/** Normalizes URL-bearing migration payload fields without changing semantic identifiers. */
public final class MigrationUrlNormalizer {
    private static final Pattern HTTP = Pattern.compile("http://", Pattern.CASE_INSENSITIVE);
    private static final Set<String> URL_FIELDS = Set.of(
            "url", "uri", "repository", "main_entity_of_page", "quality_annotation", "license",
            "data_source", "landing_page", "documentation", "template", "body_template");
    private static final Set<String> IDENTIFIER_FIELDS = Set.of(
            "id", "uid", "source_id", "resource_id", "concept_id", "entity_type", "resource_type", "type", "property",
            "identifier", "identifiers", "persistent_identifiers", "name", "title", "description", "keywords",
            "categories", "providers", "creators", "contact_points", "default", "enum", "value");

    private MigrationUrlNormalizer() {}

    /** Updates the supplied export payload and returns the number of changed string values. */
    public static int normalize(JsonObject payload) {
        return payload == null ? 0 : normalizeObject(payload);
    }

    private static int normalizeObject(JsonObject object) {
        int changed = 0;
        for (String key : object.keySet()) {
            if (IDENTIFIER_FIELDS.contains(key.toLowerCase(Locale.ROOT))) continue;
            JsonElement value = object.get(key);
            if (value == null || value.isJsonNull()) continue;
            if (value.isJsonObject()) {
                changed += normalizeObject(value.getAsJsonObject());
            } else if (value.isJsonArray()) {
                changed += normalizeArray(value.getAsJsonArray(), isUrlField(key));
            } else if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()
                    && (isUrlField(key) || isAbsoluteHttpUrl(value.getAsString()))) {
                String original = value.getAsString();
                String normalized = HTTP.matcher(original).replaceAll("https://");
                if (!original.equals(normalized)) {
                    object.addProperty(key, normalized);
                    changed++;
                }
            }
        }
        return changed;
    }

    private static int normalizeArray(JsonArray array, boolean urlValues) {
        int changed = 0;
        for (int i = 0; i < array.size(); i++) {
            JsonElement value = array.get(i);
            if (value == null || value.isJsonNull()) continue;
            if (value.isJsonObject()) {
                changed += normalizeObject(value.getAsJsonObject());
            } else if (value.isJsonArray()) {
                changed += normalizeArray(value.getAsJsonArray(), urlValues);
            } else if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()
                    && (urlValues || isAbsoluteHttpUrl(value.getAsString()))) {
                String original = value.getAsString();
                String normalized = HTTP.matcher(original).replaceAll("https://");
                if (!original.equals(normalized)) {
                    array.set(i, new JsonPrimitive(normalized));
                    changed++;
                }
            }
        }
        return changed;
    }

    private static boolean isUrlField(String key) {
        String normalized = key.toLowerCase(Locale.ROOT);
        return URL_FIELDS.contains(normalized) || normalized.endsWith("url") || normalized.endsWith("uri") || normalized.endsWith("_template");
    }

    private static boolean isAbsoluteHttpUrl(String value) {
        try {
            URI uri = URI.create(value.trim());
            return uri.getHost() != null && ("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()));
        } catch (IllegalArgumentException e) {
            return false;
        }
    }
}
