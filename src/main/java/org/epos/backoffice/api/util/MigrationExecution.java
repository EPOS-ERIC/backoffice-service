package org.epos.backoffice.api.util;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonElement;
import com.google.gson.JsonPrimitive;
import commonapis.LinkedEntityAPI;
import metadataapis.*;
import model.StatusType;
import org.epos.backoffice.bean.*;
import org.epos.eposdatamodel.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneOffset;
import java.time.LocalDateTime;
import java.time.LocalDate;
import java.time.Year;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.math.BigDecimal;
import java.net.URLDecoder;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.text.Normalizer;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.LinkedHashSet;
import java.util.stream.Collectors;


public class MigrationExecution {

    private static final Logger log = LoggerFactory.getLogger(MigrationExecution.class);
    private static final ThreadLocal<JsonArray> migrationDebug = new ThreadLocal<>();
    public static Gson gson = new Gson();

    public static void beginMigrationDebug() {
        migrationDebug.set(new JsonArray());
    }

    public static JsonArray endMigrationDebug() {
        JsonArray events = migrationDebug.get();
        migrationDebug.remove();
        return events == null ? new JsonArray() : events;
    }

    private static void recordMigrationChange(String action, String detail) {
        JsonArray events = migrationDebug.get();
        if (events != null) {
            JsonObject event = new JsonObject();
            event.addProperty("action", action);
            event.addProperty("detail", detail);
            events.add(event);
        }
    }

    private static JsonObject placeholderDistribution(String title, String description, String sourceId, String reason) {
        String safeTitle = title == null || title.isBlank() ? "Distribution requiring review" : title;
        JsonObject result = new JsonObject();
        result.addProperty("title", safeTitle);
        result.addProperty("description", description == null || description.isBlank() ? safeTitle : description);
        result.addProperty("type", "DOWNLOADABLE_FILE");
        JsonObject file = new JsonObject();
        file.addProperty("url", "https://placeholder.invalid/distribution");
        file.addProperty("format", "application/octet-stream");
        result.add("downloadable_file", file);
        recordMigrationChange("distribution_placeholder", "Distribution " + sourceId + " (" + safeTitle + "): " + reason);
        return result;
    }

    // Record source structure without copying query literals, defaults or credentials into debug output.
    static void recordOperationAudit(Operation operation, List<Mapping> mappings) {
        JsonArray events = migrationDebug.get();
        if (events == null || operation == null) return;
        JsonObject event = new JsonObject();
        event.addProperty("action", "source_operation_audit");
        event.addProperty("operation_id", operation.getInstanceId());
        event.addProperty("method", operation.getMethod());
        String source = operation.getTemplate();
        if (source != null) {
            try {
                byte[] digest = java.security.MessageDigest.getInstance("SHA-256").digest(source.getBytes(StandardCharsets.UTF_8));
                event.addProperty("template_sha256", java.util.HexFormat.of().formatHex(digest));
            } catch (java.security.NoSuchAlgorithmException e) {
                throw new IllegalStateException("SHA-256 is unavailable", e);
            }
            JsonArray expressions = new JsonArray();
            int unrecognized = 0;
            for (SourceTemplateModel.Expression parsed : new SourceTemplateModel(source).expressions()) {
                List<String> names = parsed.auditVariables();
                if (names != null) {
                    JsonObject expression = new JsonObject();
                    expression.addProperty("operator", parsed.operator());
                    expression.add("variables", gson.toJsonTree(names));
                    expressions.add(expression);
                } else unrecognized++;
            }
            event.add("template_expressions", expressions);
            event.addProperty("unrecognized_template_expressions", unrecognized);
        }
        JsonArray fields = new JsonArray();
        for (Mapping mapping : safe(mappings)) {
            if (mapping == null) continue;
            JsonObject field = new JsonObject();
            field.addProperty("source_id", mapping.getInstanceId());
            field.addProperty("name", mapping.getVariable());
            field.addProperty("range", mapping.getRange());
            field.addProperty("property", mapping.getProperty());
            field.addProperty("required", bool(mapping.getRequired()));
            field.addProperty("read_only", bool(mapping.getReadOnlyValue()));
            field.addProperty("multiple_values", bool(mapping.getMultipleValues()));
            field.addProperty("has_default", mapping.getDefaultValue() != null && !mapping.getDefaultValue().isBlank());
            field.addProperty("choice_count", safe(mapping.getParamValue()).size());
            fields.add(field);
        }
        event.add("mappings", fields);
        events.add(event);
    }

    // =====================================================================
    // Null / existence check helpers
    // =====================================================================

    private static boolean isAdmin(User user) {
        return user != null && Boolean.TRUE.equals(user.getIsAdmin());
    }

    /** Returns an empty list instead of null. */
    private static <T> List<T> safe(List<T> list) {
        return list == null ? Collections.emptyList() : list;
    }

    /** First non-null element of the list, or null if the list is null/empty. */
    private static <T> T first(List<T> list) {
        if (list == null) return null;
        if (list.stream().filter(java.util.Objects::nonNull).limit(2).count() > 1) {
            recordMigrationChange("first_value_selected", "Multiple source values found; only the first non-null value was exported");
        }
        for (T t : list) {
            if (t != null) return t;
        }
        return null;
    }

    private static String str(Object o) {
        return o == null ? null : o.toString();
    }

    static String descriptionOrName(String description, String name) {
        if (description != null && !description.isBlank()) return description;
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Cannot fill empty description: name or title is missing");
        }
        log.warn("Using resource name or title for an empty description");
        recordMigrationChange("description_fallback", "Empty description replaced with resource name or title");
        return name;
    }

    private static String timestamp(LocalDateTime value) {
        if (value == null) return null;
        recordMigrationChange("timestamp_utc", "Source local timestamp exported assuming UTC");
        return value.atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
    }

    private static String migrationFormat(String value) {
        String result = FileTypeMapper.toMimeType(value);
        if (!java.util.Objects.equals(value, result)) {
            recordMigrationChange("format_normalized", "Converted source file type to a MIME type");
        }
        return result;
    }

    private static boolean bool(Object o) {
        return o != null && Boolean.parseBoolean(o.toString());
    }

    private static <T> List<T> singletonOrEmpty(T value) {
        List<T> out = new ArrayList<>();
        if (value != null) out.add(value);
        return out;
    }

    /** Safe cast: null if the object is null or not of the expected type. */
    private static <T> T cast(Object o, Class<T> cls) {
        return cls.isInstance(o) ? cls.cast(o) : null;
    }

    /** Resolves a LinkedEntity, checking that it exists and is of the expected type. */
    private static <T> T resolve(LinkedEntity le, Class<T> cls) {
        if (le == null) return null;
        return cast(LinkedEntityAPI.retrieveFromLinkedEntity(le), cls);
    }

    private static Long parseLong(String value) {
        if (value == null || value.isBlank()) return null;
        try {
            return Long.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    static List<String> splitKeywords(String keywords) {
        if (keywords == null || keywords.isBlank()) return new ArrayList<>();
        List<String> result = new ArrayList<>();
        for (String keyword : keywords.split(",")) {
            String original = keyword.trim();
            if (original.isEmpty()) continue;
            String normalized = Normalizer.normalize(original, Normalizer.Form.NFKD)
                    .replaceAll("\\p{M}+", "")
                    .replaceAll("[^A-Za-z0-9 _:-]+", " ")
                    .replaceAll(" +", " ").trim();
            if (!normalized.equals(original)) {
                log.warn("Normalizing a keyword for the Gateway");
                recordMigrationChange("keyword_normalized", "Normalized keyword: " + original + " -> " + normalized);
            }
            if (!normalized.isEmpty()) result.add(normalized);
        }
        return result;
    }

    static String templateBase(Operation operation) {
        if (operation == null || operation.getTemplate() == null || operation.getTemplate().isBlank()) {
            throw new IllegalArgumentException("A web service distribution requires an operation with a template URL");
        }
        return new SourceTemplateModel(operation.getTemplate()).forHttpExport();
    }

    private static boolean isPathParameter(String template, String variable) {
        return variable != null && template.contains("{" + variable + "}");
    }

    static String dateTimeLayout(String pattern) {
        return switch (pattern.trim()) {
            case "yyyy-MM-dd", "YYYY-MM-DD" -> "YYYY-MM-DD";
            case "YYYYMMDD" -> "YYYYMMDD";
            case "YYYY" -> "YYYY";
            case "YYYY-MM-DD HH:mm" -> "YYYY-MM-DD hh:mm";
            case "YYYY-MM-DDTHH:MM:SS" -> "YYYY-MM-DDThh:mm:ss";
            case "YYYY-MM-DDThh:mm:ss.SSSZ" -> "YYYY-MM-DDThh:mm:ss.000Z";
            case "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-ddTHH:mm:ss", "YYYY-MM-DDThh:mm:ss" -> "YYYY-MM-DDThh:mm:ss";
            case "yyyy-MM-dd HH:mm:ss", "YYYY-MM-DD hh:mm:ss" -> "YYYY-MM-DD hh:mm:ss";
            case "yyyy-MM-dd'T'HH:mm:ss'Z'", "YYYY-MM-DDThh:mm:ssZ", "YYYY-MM-DDTHH:MM:SSZ" -> "YYYY-MM-DDThh:mm:ssZ";
            default -> throw new IllegalArgumentException("Unsupported legacy DATETIME pattern: " + pattern);
        };
    }

    static String dateTimeDefault(String value) {
        try {
            return OffsetDateTime.parse(value, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                    .format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
        } catch (DateTimeParseException ignored) {
            try {
                return LocalDateTime.parse(value, DateTimeFormatter.ISO_LOCAL_DATE_TIME)
                        .atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
            } catch (DateTimeParseException e) {
                try {
                    return LocalDate.parse(value, DateTimeFormatter.ISO_LOCAL_DATE)
                            .atStartOfDay().atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                } catch (DateTimeParseException invalidDate) {
                    try {
                        LocalDate date = value.matches("[0-9]{4}")
                                ? Year.parse(value).atDay(1)
                                : LocalDate.parse(value, DateTimeFormatter.BASIC_ISO_DATE);
                        return date.atStartOfDay().atOffset(ZoneOffset.UTC).format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                    } catch (DateTimeParseException invalidCompactDate) {
                        throw new IllegalArgumentException("Invalid DATETIME default: " + value, invalidCompactDate);
                    }
                }
            }
        }
    }

    private static Mapping findMapping(List<Mapping> mappings, String... names) {
        for (Mapping mapping : mappings) {
            for (String name : names) {
                if (name.equalsIgnoreCase(mapping.getVariable())) return mapping;
            }
        }
        return null;
    }

    /** Parses the legacy RFC6570 query extensions before interpreting the literal query. */
    static final class OgcTemplate {
        final String base;
        final Map<String, List<String>> fixed = new LinkedHashMap<>();
        final Set<String> compositeVariables = new LinkedHashSet<>();
        final Map<String, String> compositeQueries = new LinkedHashMap<>();
        final Set<String> unsupportedFilters = new LinkedHashSet<>();
        final Map<String, String> queryVariables = new LinkedHashMap<>();
        final List<String> providerQuery = new ArrayList<>();

        OgcTemplate(String template) {
            if (template == null || template.isBlank()) throw new IllegalArgumentException("Missing OGC template");
            SourceTemplateModel model = new SourceTemplateModel(template);
            for (SourceTemplateModel.Expression expression : model.expressions()) {
                if (!expression.isQueryExpansion()) continue;
                for (String variable : expression.body().split(",")) {
                    String name = variable.trim();
                    if (!name.isEmpty() && queryVariables.putIfAbsent(name.toLowerCase(java.util.Locale.ROOT), name) != null)
                        throw new IllegalArgumentException("Repeated OGC query variable: " + name);
                }
            }
            String cleaned = model.withoutQueryExpansions();
            int hash = cleaned.indexOf('#');
            if (hash >= 0) cleaned = cleaned.substring(0, hash);
            int start = cleaned.indexOf('?');
            int amp = cleaned.indexOf('&');
            if (start < 0 || (amp >= 0 && amp < start)) start = amp;
            base = start < 0 ? cleaned : cleaned.substring(0, start);
            if (start < 0) return;
            for (String pair : cleaned.substring(start + 1).split("&")) {
                if (pair.isEmpty()) continue;
                int equals = pair.indexOf('=');
                String key = URLDecoder.decode(equals < 0 ? pair : pair.substring(0, equals), StandardCharsets.UTF_8);
                String value = equals < 0 ? "" : pair.substring(equals + 1);
                String decodedFilter = key.equalsIgnoreCase("CQL_FILTER") || key.equalsIgnoreCase("FILTER")
                        ? URLDecoder.decode(value, StandardCharsets.UTF_8) : value;
                if (value.contains("{") || value.contains("}") || decodedFilter.contains("{") || decodedFilter.contains("}")) {
                    Matcher composite = Pattern.compile("^\\{([^{}]+)}$").matcher(value);
                    if (!composite.matches()) {
                        if (key.equalsIgnoreCase("CQL_FILTER") || key.equalsIgnoreCase("FILTER")) {
                            if (key.equalsIgnoreCase("CQL_FILTER") && isPotentialCqlBbox(decodedFilter)) {
                                addCompositeQuery(key, value);
                            } else {
                                unsupportedFilters.add(key);
                                recordMigrationChange("ogc_filter_review", key + " expression requires manual reconstruction");
                            }
                        } else {
                            addCompositeQuery(key, value);
                        }
                        continue;
                    }
                    String[] variables = composite.group(1).split(",");
                    if (variables.length == 1 && !isOgcMapReservedParameter(key, false) && !isOgcMapReservedParameter(key, true) && !isWfsReservedParameter(key)) {
                        String variable = variables[0].trim().toLowerCase(java.util.Locale.ROOT);
                        String previous = queryVariables.put(variable, key);
                        if (previous != null && !previous.equalsIgnoreCase(key)) throw new IllegalArgumentException("Ambiguous OGC query variable: " + variable);
                    } else {
                        for (String variable : variables) compositeVariables.add(variable.trim().toLowerCase(java.util.Locale.ROOT));
                        addCompositeQuery(key, value);
                        if (key.equalsIgnoreCase("FILTER") || key.equalsIgnoreCase("CQL_FILTER")) {
                            unsupportedFilters.add(key);
                            recordMigrationChange("ogc_filter_review", key + " expression requires manual reconstruction");
                        }
                    }
                    continue;
                }
                fixed.computeIfAbsent(key.toUpperCase(java.util.Locale.ROOT), k -> new ArrayList<>())
                        .add(URLDecoder.decode(value, StandardCharsets.UTF_8));
                providerQuery.add(pair);
            }
        }

        void addCompositeQuery(String key, String value) {
            if (compositeQueries.containsKey(key)) {
                if (key.equalsIgnoreCase("BBOX")) {
                    recordMigrationChange("ogc_duplicate_bbox_omitted", "Ignored repeated bbox after the first occurrence");
                    return;
                }
                throw new IllegalArgumentException("Repeated composite query: " + key);
            }
            compositeQueries.put(key, value);
        }

        String fixedValue(String... names) {
            String result = null;
            for (String name : names) for (String value : fixed.getOrDefault(name.toUpperCase(java.util.Locale.ROOT), List.of())) {
                if (result != null && !result.equals(value)) throw new IllegalArgumentException("Conflicting fixed values for " + name);
                result = value;
            }
            return result;
        }

        String endpoint(java.util.function.Predicate<String> remove) {
            List<String> retained = new ArrayList<>();
            for (String pair : providerQuery) {
                String key = URLDecoder.decode(pair.split("=", 2)[0], StandardCharsets.UTF_8);
                if (!remove.test(key)) retained.add(pair);
            }
            return base + (retained.isEmpty() ? "" : "?" + String.join("&", retained));
        }
    }

    static boolean isSafeCqlBbox(String expression) {
        String variable = "[A-Za-z_][A-Za-z0-9_]*";
        String group = "\\{" + variable + "(?:\\s*,\\s*" + variable + "){3}}";
        String separate = "\\{" + variable + "}(?:\\s*,\\s*\\{" + variable + "}){3}";
        String number = "[+-]?[0-9]+(?:\\.[0-9]+)?(?:e[+-]?[0-9]+)?";
        String fixedString = "'(?:[^'\\\\{}\\p{Cntrl}]|'')*'";
        String predicate = "(?:\\s+AND\\s+[A-Za-z_][A-Za-z0-9_.:]*\\s*(?:=|<>|<=|>=|<|>)\\s*(?:" + number + "|TRUE|FALSE|\\{" + variable + "}|'\\{" + variable + "}'|" + fixedString + "))*";
        return expression.matches("(?i)^BBOX\\(\\s*[A-Za-z_][A-Za-z0-9_.:]*\\s*,\\s*(?:" + group + "|" + separate + ")\\s*\\)" + predicate + "$");
    }

    static boolean isPotentialCqlBbox(String expression) {
        String withLiteralGeometry = expression.replaceFirst("(?i)^(BBOX\\(\\s*)\\{[A-Za-z_][A-Za-z0-9_]*}", "$1geometry");
        return isSafeCqlBbox(withLiteralGeometry);
    }

    static String ogcValue(OgcTemplate template, List<Mapping> mappings, String... names) {
        String fixed = template.fixedValue(names);
        Mapping mapping = findMapping(mappings, names);
        String selected = mapping == null ? null : mapping.getDefaultValue();
        if (selected != null && selected.isBlank()) selected = null;
        if (fixed != null && selected != null && !fixed.equalsIgnoreCase(selected.trim()))
            throw new IllegalArgumentException("Conflicting template and mapping values: " + String.join(",", names));
        return fixed != null ? fixed : selected == null ? null : selected.trim();
    }

    static String detectOgcType(String template, List<Mapping> mappings) {
        if (template == null || template.isBlank()) return null;
        if (findMapping(mappings, "service") == null
                && !Pattern.compile("(?i)(?:[?&])service=").matcher(template).find()) return null;
        OgcTemplate parsed = new OgcTemplate(template);
        String service = ogcValue(parsed, mappings, "service");
        if (service != null) {
            String upper = service.toUpperCase(java.util.Locale.ROOT);
            if (List.of("WMS", "WMTS", "WFS").contains(upper)) return upper;
        }
        return null;
    }

    static List<String> ogcChoices(OgcTemplate template, List<Mapping> mappings, String field, String... names) {
        Mapping mapping = findMapping(mappings, names);
        String fixed = template.fixedValue(names);
        if (mapping == null) {
            if (fixed == null || fixed.isBlank()) throw new IllegalArgumentException("Missing " + field);
            return List.of(fixed);
        }
        List<String> choices = mappingChoices(mapping, field);
        if (fixed != null && !choices.contains(fixed)) throw new IllegalArgumentException("Conflicting fixed value for " + field);
        return choices;
    }

    static String ogcDefault(OgcTemplate template, List<Mapping> mappings, List<String> choices, String field, String... names) {
        String value = ogcValue(template, mappings, names);
        if (value == null && choices.size() == 1) value = choices.get(0);
        if (value == null || !choices.contains(value)) throw new IllegalArgumentException("Missing or invalid default: " + field);
        return value;
    }

    static JsonObject buildOgcService(String type, String source, List<Mapping> mappings) {
        OgcTemplate template = new OgcTemplate(source);
        for (String name : List.of("filter", "cql_filter")) {
            if (template.queryVariables.containsKey(name)) {
                recordMigrationChange("ogc_filter_review", name + " query expansion requires manual reconstruction");
                throw new IllegalArgumentException("OGC filter query expansion requires manual reconstruction: " + name);
            }
        }
        for (Map.Entry<String, String> variable : template.queryVariables.entrySet()) {
            String name = variable.getKey();
            if ("WFS".equals(type) && (name.equalsIgnoreCase("bbox") || variable.getValue().equalsIgnoreCase("bbox"))) {
                recordMigrationChange("query_variable_review", "WFS BBOX query expansion requires explicit reconstruction");
                throw new IllegalArgumentException("WFS BBOX query expansion requires explicit reconstruction");
            }
            boolean reserved = "WFS".equals(type) ? isWfsReservedParameter(name) || isWfsReservedParameter(variable.getValue())
                    : isOgcMapReservedParameter(name, "WMTS".equals(type)) || isOgcMapReservedParameter(variable.getValue(), "WMTS".equals(type));
            if (!reserved && findMapping(mappings, name) == null) {
                // An undefined RFC 6570 expansion variable has no value: omit it, but retain the audit.
                recordMigrationChange("query_variable_omitted_optional", "Undefined optional OGC query variable: " + name);
            }
        }
        if (!template.unsupportedFilters.isEmpty()) {
            recordMigrationChange("ogc_filter_omitted", "Omitted unsupported OGC filter(s) to continue ingestion: " + String.join(", ", template.unsupportedFilters));
        }
        for (Map.Entry<String, String> entry : template.compositeQueries.entrySet()) {
            if (!"CQL_FILTER".equalsIgnoreCase(entry.getKey())) continue;
            if (!"WFS".equals(type)) throw new IllegalArgumentException("CQL_FILTER requires review for " + type);
            String expression = URLDecoder.decode(entry.getValue(), StandardCharsets.UTF_8);
            Matcher geometry = Pattern.compile("(?i)^(BBOX\\(\\s*)\\{([A-Za-z_][A-Za-z0-9_]*)}").matcher(expression);
            if (geometry.find()) {
                String variable = geometry.group(2);
                Mapping mapping = uniqueMapping(mappings, variable);
                String selected = mapping == null ? null : mapping.getDefaultValue();
                if (mapping == null || !bool(mapping.getReadOnlyValue()) || bool(mapping.getMultipleValues())
                        || selected == null || !selected.matches("[A-Za-z_][A-Za-z0-9_.:]*")
                        || safe(mapping.getParamValue()).stream().anyMatch(value -> !selected.equals(value))
                        || template.queryVariables.containsKey(variable.toLowerCase(java.util.Locale.ROOT))) {
                    throw new IllegalArgumentException("CQL BBOX geometry must have one fixed, read-only identifier: " + variable);
                }
                expression = geometry.replaceFirst(Matcher.quoteReplacement(geometry.group(1) + selected));
                if (!isSafeCqlBbox(expression)) throw new IllegalArgumentException("Unsupported CQL BBOX geometry expression");
                entry.setValue(expression);
                recordMigrationChange("cql_geometry_inlined", "Inlined a fixed, read-only CQL geometry mapping");
            }
            Set<String> roles = new LinkedHashSet<>();
            int bboxEnd = expression.indexOf(')');
            if (bboxEnd < 0) throw new IllegalArgumentException("Invalid CQL BBOX expression");
            for (String name : compositeVariableNames(expression.substring(0, bboxEnd + 1))) {
                Mapping mapping = findMapping(mappings, name);
                String property = mapping == null || mapping.getProperty() == null ? "" : mapping.getProperty();
                if (property.contains("west")) roles.add("MIN_LON");
                else if (property.contains("east")) roles.add("MAX_LON");
                else if (property.contains("south")) roles.add("MIN_LAT");
                else if (property.contains("north")) roles.add("MAX_LAT");
                else throw new IllegalArgumentException("CQL BBOX coordinate requires an unambiguous spatial role: " + name);
            }
            if (roles.size() != 4) throw new IllegalArgumentException("CQL BBOX requires four distinct spatial roles");
            Matcher predicate = Pattern.compile("(?i)\\s+AND\\s+[A-Za-z_][A-Za-z0-9_.:]*\\s*(=|<>|<=|>=|<|>)\\s*(?:'\\{([A-Za-z_][A-Za-z0-9_]*)}'|\\{([A-Za-z_][A-Za-z0-9_]*)})").matcher(expression.substring(bboxEnd + 1));
            while (predicate.find()) {
                boolean quoted = predicate.group(2) != null;
                String name = quoted ? predicate.group(2) : predicate.group(3);
                Mapping mapping = uniqueMapping(mappings, name);
                if (mapping == null || bool(mapping.getMultipleValues()))
                    throw new IllegalArgumentException("CQL predicate requires a single-valued mapping: " + name);
                String kind = parameterKind(mapping);
                String property = mapping.getProperty() == null ? "" : mapping.getProperty();
                if ((quoted && (!isExplicitStringRange(mapping) || !List.of("=", "<>").contains(predicate.group(1))))
                        || (!quoted && !isNumericKind(kind) && !"BOOLEAN".equals(kind))
                        || ("BOOLEAN".equals(kind) && !List.of("=", "<>").contains(predicate.group(1)))
                        || List.of("west", "east", "south", "north", "startDate", "endDate").stream().anyMatch(property::contains))
                    throw new IllegalArgumentException("CQL predicate requires a compatible explicit scalar mapping: " + name);
                if (quoted && ((mapping.getDefaultValue() != null && !isSafeCqlString(mapping.getDefaultValue()))
                        || safe(mapping.getParamValue()).stream().anyMatch(value -> value == null || !isSafeCqlString(value))))
                    throw new IllegalArgumentException("CQL string mapping contains unsupported characters: " + name);
            }
            recordMigrationChange("cql_bbox_migrated", "Converted WFS CQL BBOX using four spatial roles in source order");
        }
        String uriBase = template.base.replaceAll("\\{[A-Za-z0-9_.%-]+}", "placeholder");
        URI endpoint = URI.create(uriBase);
        if (endpoint.getHost() == null || !("http".equals(endpoint.getScheme()) || "https".equals(endpoint.getScheme())))
            throw new IllegalArgumentException("OGC endpoint must be an absolute HTTP(S) URL");
        if (!"WFS".equals(type) && template.base.contains("{"))
            throw new IllegalArgumentException("WMS/WMTS capabilities URL cannot contain path variables");
        if ("WFS".equals(type)) {
            OgcWebServiceDraft.Wfs service = new OgcWebServiceDraft.Wfs();
            String url = template.endpoint(name -> List.of("SERVICE", "REQUEST", "VERSION", "TYPENAME", "TYPENAMES", "OUTPUTFORMAT", "MAXFEATURES", "COUNT", "BBOX", "SRSNAME").contains(name.toUpperCase(java.util.Locale.ROOT)));
            if (template.fixedValue("srsname") != null || !template.compositeVariables.isEmpty())
                recordMigrationChange("wfs_spatial_request_review", "WFS spatial defaults and axis order require operational review");
            service.getFeatureTemplateUrl = url;
            String version = ogcValue(template, mappings, "version");
            if (version == null || version.isBlank()) {
                version = "2.0.0";
                recordMigrationChange("wfs_version_defaulted", "WFS version absent in source; assumed 2.0.0 and requires provider verification");
            } else if (version.matches("2\\.0\\.[0-9]+") && !"2.0.0".equals(version)) {
                String sourceVersion = version;
                version = "2.0.0";
                recordMigrationChange("wfs_version_normalized", "WFS version " + sourceVersion + " mapped to 2.0.0; verify provider compatibility");
            } else if (!List.of("1.1.0", "2.0.0").contains(version)) {
                throw new IllegalArgumentException("Unsupported WFS version: " + version);
            }
            service.version = version;
            List<String> types = ogcChoices(template, mappings, "feature_types", "typename", "typenames");
            service.featureTypes = types;
            service.defaultFeatureType = ogcDefault(template, mappings, types, "feature_types", "typename", "typenames");
            List<String> formats = ogcChoices(template, mappings, "output_formats", "outputformat");
            service.outputFormats = formats;
            service.defaultOutputFormat = ogcDefault(template, mappings, formats, "output_formats", "outputformat");
            Mapping limit = findMapping(mappings, "count", "maxfeatures");
            String limitValue = ogcValue(template, mappings, "count", "maxfeatures");
            if (limitValue != null) {
                long n = Long.parseLong(limitValue);
                if (n <= 0) throw new IllegalArgumentException("WFS result limit must be positive");
                service.resultLimit = n;
            }
            service.resultLimitEditable = limit != null && !bool(limit.getReadOnlyValue());
            service.parameters = ogcCustomParameters(template, mappings, type);
            JsonObject formatParameter = new JsonObject();
            formatParameter.addProperty("name", "outputFormat");
            formatParameter.addProperty("label", "Output format");
            formatParameter.addProperty("location", "QUERY");
            formatParameter.addProperty("kind", "STRING");
            formatParameter.addProperty("role", "FORMAT");
            formatParameter.addProperty("position", service.parameters.size());
            formatParameter.addProperty("required", false);
            formatParameter.addProperty("read_only", true);
            formatParameter.addProperty("multiple_values", false);
            formatParameter.addProperty("explode", false);
            formatParameter.add("default", gson.toJsonTree(List.of(service.defaultOutputFormat)));
            formatParameter.add("enum", gson.toJsonTree(formats));
            service.parameters.add(formatParameter);
            recordMigrationChange("wfs_format_parameter_migrated", "Configured WFS outputFormat with the source format choices");
            return gson.toJsonTree(service).getAsJsonObject();
        } else {
            if (!"WMS".equals(type) && !"WMTS".equals(type)) throw new IllegalArgumentException("Unsupported OGC service type: " + type);
            String url = template.endpoint(name -> isOgcMapReservedParameter(name, "WMTS".equals(type)) && !name.equalsIgnoreCase("version"));
            String capabilitiesUrl = url + (url.contains("?") ? "&" : "?") + "service=" + type + "&request=GetCapabilities";
            String[] layerNames = "WMS".equals(type) ? new String[]{"layers", "layer"} : new String[]{"layer"};
            List<String> layers = ogcChoices(template, mappings, "layers", layerNames);
            String defaultLayer = ogcDefault(template, mappings, layers, "layers", layerNames);
            if ("WMS".equals(type) && layers.stream().anyMatch(name -> name.contains(",")))
                throw new IllegalArgumentException("WMS layer combinations require manual review");
            Mapping style = findMapping(mappings, "WMS".equals(type) ? "styles" : "style", "style");
            String fixedStyle = template.fixedValue("WMS".equals(type) ? "styles" : "style");
            if (fixedStyle != null && fixedStyle.isBlank()) fixedStyle = null;
            if (style != null && (style.getDefaultValue() == null || style.getDefaultValue().isBlank())
                    && safe(style.getParamValue()).stream().noneMatch(value -> value != null && !value.isBlank())) {
                recordMigrationChange("ogc_style_defaulted", type + " style mapping has no values; using provider default");
                style = null;
            }
            List<OgcWebServiceDraft.Layer> configured = new ArrayList<>();
            for (String name : layers) {
                OgcWebServiceDraft.Layer layer = new OgcWebServiceDraft.Layer();
                layer.name = name;
                if (style != null && layers.size() == 1) {
                    List<String> styles = mappingChoices(style, "styles");
                    layer.styles = styles;
                    layer.defaultStyle = mappingDefault(style, styles, "styles");
                } else if (fixedStyle != null && layers.size() == 1) {
                    layer.styles = List.of(fixedStyle);
                    layer.defaultStyle = fixedStyle;
                } else if ("WMS".equals(type)) {
                    layer.styles = List.of("");
                    layer.defaultStyle = "";
                }
                configured.add(layer);
            }
            if (style != null && layers.size() > 1) recordMigrationChange("styles_ambiguous_default", "Layer/style association requires review");
            if ("WMS".equals(type)) {
                OgcWebServiceDraft.Wms service = new OgcWebServiceDraft.Wms();
                service.capabilitiesUrl = capabilitiesUrl;
                service.defaultLayer = defaultLayer;
                service.layers = configured;
                Mapping transparency = findMapping(mappings, "transparent");
                service.transparencyEditable = transparency != null && !bool(transparency.getReadOnlyValue());
                service.defaultTransparency = bool(ogcValue(template, mappings, "transparent"));
                service.getMapParameters = ogcCustomParameters(template, mappings, type);
                return gson.toJsonTree(service).getAsJsonObject();
            }
            OgcWebServiceDraft.Wmts service = new OgcWebServiceDraft.Wmts();
            service.capabilitiesUrl = capabilitiesUrl;
            service.defaultLayer = defaultLayer;
            service.layers = configured;
            service.getTileParameters = ogcCustomParameters(template, mappings, type);
            return gson.toJsonTree(service).getAsJsonObject();
        }
    }

    private static JsonArray ogcCustomParameters(OgcTemplate template, List<Mapping> mappings, String type) {
        JsonArray result = new JsonArray();
        for (Mapping mapping : mappings) {
            String name = mapping.getVariable();
            if (name == null || name.isBlank()) continue;
            boolean compositeChild = template.compositeQueries.entrySet().stream().anyMatch(entry ->
                    supportsOgcComposite(type, entry.getKey())
                    && compositeVariableNames(entry.getValue()).stream().anyMatch(variable -> variable.equalsIgnoreCase(name)));
            if (compositeChild && template.queryVariables.containsKey(name.toLowerCase(java.util.Locale.ROOT)))
                throw new IllegalArgumentException("Composite variable also used independently: " + name);
            if ("WFS".equals(type) ? isWfsReservedParameter(name) : isOgcMapReservedParameter(name, "WMTS".equals(type))) continue;
            boolean path = isPathParameter(template.base, name);
            String queryName = compositeChild ? name : template.queryVariables.get(name.toLowerCase(java.util.Locale.ROOT));
            if (!path && queryName == null) {
                recordMigrationChange("ogc_unused_mapping", "OGC mapping is not referenced by the template: " + name);
                continue;
            }
            if (path && !"WFS".equals(type)) throw new IllegalArgumentException("WMS/WMTS capabilities URL cannot contain path variables: " + name);
            if (queryName != null && ("WFS".equals(type) ? isWfsReservedParameter(queryName) : isOgcMapReservedParameter(queryName, "WMTS".equals(type)))) continue;
            HTTPDatasetExport.Parameter parameter = new HTTPDatasetExport.Parameter();
            parameter.setName(path ? name : queryName);
            parameter.setLabel(mapping.getLabel() == null || mapping.getLabel().isBlank() ? name : mapping.getLabel());
            parameter.setKind(parameterKind(mapping));
            if (isNumericKind(parameterKind(mapping))) {
                parameter.setMinimum(nonBlank(mapping.getMinValue()));
                parameter.setMaximum(nonBlank(mapping.getMaxValue()));
            }
            parameter.setPosition(result.size());
            parameter.setLocation(path ? "PATH" : "QUERY");
            parameter.setRequired(bool(mapping.getRequired()));
            parameter.setReadOnly(bool(mapping.getReadOnlyValue()));
            if (compositeChild && mapping.getProperty() != null) {
                String property = mapping.getProperty();
                if (property.contains("west")) parameter.setRole("MIN_LON");
                if (property.contains("east")) parameter.setRole("MAX_LON");
                if (property.contains("south")) parameter.setRole("MIN_LAT");
                if (property.contains("north")) parameter.setRole("MAX_LAT");
                if (property.contains("startDate")) parameter.setRole("START_DATE");
                if (property.contains("endDate")) parameter.setRole("END_DATE");
            }
            boolean multiple = bool(mapping.getMultipleValues());
            parameter.setMultipleValues(multiple);
            parameter.setExplode(multiple);
            if (mapping.getDefaultValue() != null && !mapping.getDefaultValue().isBlank()) parameter.setDefaultValues(List.of(mapping.getDefaultValue()));
            else if (bool(mapping.getRequired()) || path) throw new IllegalArgumentException("Required OGC parameter has no default: " + name);
            if (mapping.getParamValue() != null && !mapping.getParamValue().isEmpty()) parameter.setEnumValues(new ArrayList<>(mapping.getParamValue()));
            if (mapping.getValuePattern() != null && !mapping.getValuePattern().isBlank()) parameter.setPattern(mapping.getValuePattern());
            result.add(gson.toJsonTree(parameter));
        }
        JsonObject holder = new JsonObject();
        holder.add("parameters", result);
        for (Map.Entry<String, String> entry : template.compositeQueries.entrySet()) {
            if (supportsOgcComposite(type, entry.getKey())) {
                Set<String> quoted = new LinkedHashSet<>();
                if ("CQL_FILTER".equalsIgnoreCase(entry.getKey())) {
                    Matcher strings = Pattern.compile("'\\{([A-Za-z_][A-Za-z0-9_]*)}'").matcher(URLDecoder.decode(entry.getValue(), StandardCharsets.UTF_8));
                    while (strings.find()) quoted.add(strings.group(1));
                }
                migrateCompositeQuery(holder, template.base, entry.getKey(), entry.getValue(), quoted);
            }
        }
        return holder.getAsJsonArray("parameters");
    }

    private static boolean supportsOgcComposite(String type, String key) {
        if ("WFS".equals(type)) return "BBOX".equalsIgnoreCase(key) || "CQL_FILTER".equalsIgnoreCase(key) || !isWfsReservedParameter(key);
        return !isOgcMapReservedParameter(key, "WMTS".equals(type));
    }

    private static List<String> compositeVariableNames(String expression) {
        List<String> result = new ArrayList<>();
        Matcher variables = Pattern.compile("\\{([^{}]+)}").matcher(URLDecoder.decode(expression, StandardCharsets.UTF_8));
        while (variables.find()) for (String part : variables.group(1).split(",", -1)) result.add(part.trim());
        return result;
    }

    static String parameterKind(Mapping mapping) {
        String range = mapping.getRange();
        if (range == null) return "STRING";
        String normalized = range.trim().toLowerCase(java.util.Locale.ROOT);
        normalized = normalized.replaceFirst("^(?:xsd:|https?://www\\.w3\\.org/2001/xmlschema#)", "");
        if (List.of("boolean", "bool").contains(normalized)) return "BOOLEAN";
        if (List.of("integer", "int", "long").contains(normalized)) return "INTEGER";
        if (List.of("number", "float", "double", "decimal").contains(normalized)) return "FLOAT";
        return "STRING";
    }

    private static boolean isNumericKind(String kind) { return "INTEGER".equals(kind) || "FLOAT".equals(kind); }
    private static String nonBlank(String value) { return value == null || value.isBlank() ? null : value; }
    private static boolean isExplicitStringRange(Mapping mapping) {
        if (mapping.getRange() == null) return false;
        return mapping.getRange().trim().toLowerCase(java.util.Locale.ROOT)
                .replaceFirst("^(?:xsd:|https?://www\\.w3\\.org/2001/xmlschema#)", "").equals("string");
    }
    private static boolean isSafeCqlString(String value) {
        return value.codePoints().noneMatch(c -> c == '\\' || Character.isISOControl(c));
    }

    private static Mapping uniqueMapping(List<Mapping> mappings, String... names) {
        Mapping found = null;
        for (Mapping mapping : mappings) {
            for (String name : names) {
                if (name.equalsIgnoreCase(mapping.getVariable())) {
                    if (found != null && found != mapping) throw new IllegalArgumentException("Ambiguous coordinate mapping: " + String.join(", ", names));
                    found = mapping;
                    break;
                }
            }
        }
        return found;
    }

    static List<String> mappingChoices(Mapping mapping, String field) {
        if (mapping == null) throw new IllegalArgumentException("Required mapping missing: " + field);
        List<String> choices = safe(mapping.getParamValue()).stream()
                .filter(value -> value != null && !value.isBlank())
                .map(String::trim).distinct().collect(Collectors.toCollection(ArrayList::new));
        String selected = mapping.getDefaultValue();
        if (selected != null && !selected.isBlank() && !choices.contains(selected.trim())) choices.add(selected.trim());
        if (choices.isEmpty()) throw new IllegalArgumentException("Mapping has no choices: " + field);
        return choices;
    }

    static String mappingDefault(Mapping mapping, List<String> choices, String field) {
        String selected = mapping.getDefaultValue();
        if (selected != null && !selected.isBlank()) return selected.trim();
        if (choices.size() == 1) return choices.get(0);
        throw new IllegalArgumentException("Mapping has multiple choices without a default: " + field);
    }

    private static boolean isWfsReservedParameter(String name) {
        return name != null && List.of("SERVICE", "REQUEST", "VERSION", "ACCEPTVERSIONS", "ACCEPTFORMATS", "SECTIONS", "UPDATESEQUENCE", "TYPENAME", "TYPENAMES", "OUTPUTFORMAT", "MAXFEATURES", "COUNT", "BBOX", "SRSNAME", "PROPERTYNAME", "FEATUREVERSION", "FEATUREID", "RESOURCEID", "FILTER", "FILTER_LANGUAGE", "SORTBY", "RESULTTYPE", "STARTINDEX", "NAMESPACE", "NAMESPACES", "ALIASES", "RESOLVE", "RESOLVEDEPTH", "RESOLVETIMEOUT", "STOREDQUERY_ID").contains(name.toUpperCase(java.util.Locale.ROOT));
    }

    private static boolean isOgcMapReservedParameter(String name, boolean tile) {
        if (name == null) return false;
        String upper = name.toUpperCase(java.util.Locale.ROOT);
        if (tile) return List.of("SERVICE", "REQUEST", "VERSION", "LAYER", "STYLE", "FORMAT", "TILEMATRIXSET", "TILEMATRIX", "TILEROW", "TILECOL").contains(upper);
        return List.of("SERVICE", "VERSION", "REQUEST", "LAYERS", "STYLES", "SRS", "CRS", "BBOX", "WIDTH", "HEIGHT", "FORMAT", "TRANSPARENT", "BGCOLOR", "EXCEPTIONS").contains(upper);
    }

    // Legacy mappings carry a property URI and string enum values. The draft API
    // represents the former as a role and expects enum options as objects.
    static void normalizeDraftParameters(JsonObject item) {
        normalizeDraftParameters(item, false);
    }

    static void normalizeDraftParameters(JsonObject item, boolean allowPlaceholder) {
        JsonObject metadata = item.has("metadata") && item.get("metadata").isJsonObject()
                ? item.getAsJsonObject("metadata") : null;
        if (metadata == null || !metadata.has("distributions") || !metadata.get("distributions").isJsonArray()) return;
        JsonArray retained = new JsonArray();
        for (JsonElement distribution : metadata.getAsJsonArray("distributions")) {
            if (!distribution.isJsonObject()) {
                retained.add(distribution);
                continue;
            }
            JsonObject object = distribution.getAsJsonObject();
            if (!object.has("web_service") || !object.get("web_service").isJsonObject()) {
                retained.add(distribution);
                continue;
            }
            JsonObject service = object.getAsJsonObject("web_service");
            try {
                recordMigrationChange("web_service_checked", "Checked web service for distribution " + object.get("title"));
                if (!service.has("capabilities_url") || !service.has("type") || !List.of("WMS", "WMTS").contains(service.get("type").getAsString())) {
                    normalizeQueryPlaceholders(service);
                }
                if (service.has("type") && service.has("capabilities_url")) {
                    String serviceType = service.get("type").getAsString();
                    if ("WMS".equals(serviceType) || "WMTS".equals(serviceType)) {
                        String originalUrl = service.get("capabilities_url").getAsString();
                        String capabilitiesUrl = normalizeCapabilitiesUrl(originalUrl, serviceType);
                        if (!originalUrl.equals(capabilitiesUrl)) {
                            recordMigrationChange("capabilities_url_normalized", "Converted " + serviceType + " operation URL to GetCapabilities");
                            service.addProperty("capabilities_url", capabilitiesUrl);
                        }
                    }
                }
                for (String field : List.of("parameters", "body_parameters", "get_map_parameters", "get_tile_parameters", "get_feature_info_parameters")) {
                    if (!service.has(field) || !service.get(field).isJsonArray()) continue;
                    normalizeParameterArray(service.getAsJsonArray(field));
                }
                if (service.has("type") && List.of("HTTP", "DYNAMIC", "WFS").contains(service.get("type").getAsString())) {
                    normalizeIncompleteRoles(service);
                }
                if (service.has("type") && "WFS".equals(service.get("type").getAsString())
                        && service.has("default_output_format")) {
                    service.add("format", service.remove("default_output_format"));
                    service.remove("output_formats");
                    recordMigrationChange("wfs_format_migrated", "Mapped the default WFS output format to format");
                }
                retained.add(distribution);
            } catch (IllegalArgumentException e) {
                if (!allowPlaceholder) throw e;
                String kind = service.has("type") ? service.get("type").getAsString() : "";
                String title = object.has("title") && !object.get("title").isJsonNull() ? object.get("title").getAsString() : null;
                String description = object.has("description") && !object.get("description").isJsonNull() ? object.get("description").getAsString() : null;
                retained.add(placeholderDistribution(title, description, "unknown", kind + ": " + e.getMessage()));
            }
        }
        metadata.add("distributions", retained);
    }

    private static void normalizeIncompleteRoles(JsonObject service) {
        if (!service.has("parameters") || !service.get("parameters").isJsonArray()) return;
        List<JsonObject> parameters = new ArrayList<>();
        for (JsonElement element : service.getAsJsonArray("parameters")) {
            JsonObject parameter = element.getAsJsonObject();
            parameters.add(parameter);
            if (parameter.has("parameters") && parameter.get("parameters").isJsonArray()) {
                for (JsonElement child : parameter.getAsJsonArray("parameters")) parameters.add(child.getAsJsonObject());
            }
        }
        for (List<String> roles : List.of(List.of("MIN_LON", "MIN_LAT", "MAX_LON", "MAX_LAT"), List.of("START_DATE", "END_DATE"))) {
            Set<String> seen = new LinkedHashSet<>();
            for (JsonObject parameter : parameters) {
                if (parameter.has("role") && roles.contains(parameter.get("role").getAsString())) seen.add(parameter.get("role").getAsString());
            }
            if (!seen.isEmpty() && seen.size() != roles.size()) {
                for (JsonObject parameter : parameters) {
                    if (parameter.has("role") && seen.contains(parameter.get("role").getAsString())) {
                        recordMigrationChange("incomplete_role_removed", "Removed incomplete role " + parameter.get("role").getAsString() + " from parameter " + parameter.get("name"));
                        parameter.remove("role");
                    }
                }
            }
        }
    }

    static void retainLegacyGeographicDistribution(JsonObject service, String kind, RuntimeException cause) {
        JsonObject raw = service.deepCopy();
        recordMigrationChange("distribution_retained_for_review",
                kind + " distribution retained for manual completion: " + cause.getMessage());
        log.warn("Retaining {} distribution for manual completion: {}", kind, cause.getMessage());
        service.add("_review_original_service", raw);
        service.addProperty("type", "HTTP");
        service.addProperty("template_url", raw.has("template_url") ? raw.get("template_url").getAsString()
                : raw.has("get_feature_template_url") ? raw.get("get_feature_template_url").getAsString()
                : raw.has("capabilities_url") ? raw.get("capabilities_url").getAsString() : "https://invalid.example.invalid");
        service.addProperty("method", raw.has("method") ? raw.get("method").getAsString() : "GET");
        service.addProperty("format", raw.has("format") ? raw.get("format").getAsString() : "application/octet-stream");
        if (!service.has("parameters")) service.add("parameters", new JsonArray());
    }

    static String normalizeCapabilitiesUrl(String template, String serviceType) {
        if (!"WMS".equals(serviceType) && !"WMTS".equals(serviceType)) {
            throw new IllegalArgumentException("Unsupported capabilities service type: " + serviceType);
        }
        String cleaned = template.replaceAll("\\{[?&][^{}]*}", "");
        int fragment = cleaned.indexOf('#');
        if (fragment >= 0) cleaned = cleaned.substring(0, fragment);
        int queryStart = cleaned.indexOf('?');
        String base = queryStart < 0 ? cleaned : cleaned.substring(0, queryStart);
        List<String> query = new ArrayList<>();
        if (queryStart >= 0) {
            for (String pair : cleaned.substring(queryStart + 1).split("&")) {
                if (pair.isEmpty() || pair.contains("{") || pair.contains("}")) continue;
                int equals = pair.indexOf('=');
                String key = URLDecoder.decode(equals < 0 ? pair : pair.substring(0, equals), StandardCharsets.UTF_8);
                if (key.equalsIgnoreCase("version") || !isOgcMapReservedParameter(key, "WMTS".equals(serviceType))) {
                    query.add(pair);
                } else {
                    recordMigrationChange("capabilities_url_standard_parameters_removed",
                            "Removed fixed WMS/WMTS request parameters managed by the lifecycle");
                }
            }
        }
        query.add("service=" + serviceType);
        query.add("request=GetCapabilities");
        String result = base + "?" + String.join("&", query);
        URI uri = URI.create(result);
        if (uri.getHost() == null || !("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))) {
            throw new IllegalArgumentException("Capabilities URL must be an absolute HTTP(S) URL");
        }
        return result;
    }

    static void normalizeQueryPlaceholders(JsonObject service) {
        String field = service.has("get_feature_template_url") && "WFS".equals(service.get("type").getAsString())
                ? "get_feature_template_url" : "template_url";
        if (!service.has(field)) return;
        String template = service.get(field).getAsString();
        int separator = template.indexOf('?');
        if (separator < 0) return;
        boolean expansionAtQueryStart = separator > 0 && template.charAt(separator - 1) == '{';
        String path = template.substring(0, expansionAtQueryStart ? separator - 1 : separator);
        StringBuffer query = new StringBuffer();
        Set<String> expandedVariables = new LinkedHashSet<>();
        int cursor = expansionAtQueryStart ? separator - 1 : separator + 1;
        for (SourceTemplateModel.Expression continuation : new SourceTemplateModel(template).expressions()) {
            if (!continuation.isQueryExpansion()) continue;
            query.append(template, cursor, continuation.start());
            for (String rawVariable : continuation.body().split(",", -1)) {
                String variable = rawVariable.trim();
                if (!expandedVariables.add(variable)) {
                    recordMigrationChange("duplicate_query_variable_omitted", "Repeated query expansion variable: " + variable);
                    continue;
                }
                if (!variable.matches("[A-Za-z0-9_.%-]+(?:\\[[A-Za-z0-9_.%-]*\\])*") || path.contains("{" + variable + "}")) {
                    throw new IllegalArgumentException("Unsupported query template variable: " + variable);
                }
                JsonObject found = null;
                if (service.has("parameters") && service.get("parameters").isJsonArray()) {
                    for (JsonElement element : service.getAsJsonArray("parameters")) {
                        JsonObject parameter = element.getAsJsonObject();
                        if (parameter.has("name") && variable.equals(parameter.get("name").getAsString())) {
                            if (found != null) throw new IllegalArgumentException("Ambiguous query placeholder: " + variable);
                            found = parameter;
                        }
                    }
                }
                if (found == null) {
                    recordMigrationChange("query_variable_omitted_optional", "Undefined optional query variable: " + variable);
                } else {
                    found.addProperty("location", "QUERY");
                    recordMigrationChange("query_variable_migrated", "Migrated query variable: " + variable);
                }
            }
            cursor = continuation.end();
        }
        query.append(template, cursor, template.length());
        List<String> fixed = new ArrayList<>();
        Pattern placeholder = Pattern.compile("^\\{([^{}]+)}$");
        for (String pair : query.toString().split("&", -1)) {
            int equals = pair.indexOf('=');
            String value = equals < 0 ? "" : pair.substring(equals + 1);
            Matcher match = placeholder.matcher(value);
            if ((match.matches() && match.group(1).contains(",")) || (!match.matches() && (value.contains("{") || value.contains("}")))) {
                if (equals < 0) throw new IllegalArgumentException("Composite query has no name: " + pair);
                String key = URLDecoder.decode(pair.substring(0, equals), StandardCharsets.UTF_8);
                if (key.equalsIgnoreCase("BBOX") && hasTemplateParameter(service, key)) {
                    recordMigrationChange("duplicate_bbox_omitted", "Ignored repeated HTTP bbox after the first occurrence");
                    continue;
                }
                Matcher referenced = Pattern.compile("\\{([^{}]+)}").matcher(value);
                while (referenced.find()) for (String part : referenced.group(1).split(",")) {
                    if (expandedVariables.contains(part.trim()))
                        throw new IllegalArgumentException("Composite variable also used independently: " + part.trim());
                }
                migrateCompositeQuery(service, path, key, value);
                continue;
            }
            if (!match.matches()) {
                if (pair.contains("{") || pair.contains("}")) throw new IllegalArgumentException("Unsupported query template expression: " + pair);
                if (!pair.isEmpty()) fixed.add(pair);
                continue;
            }
            String variable = match.group(1);
            String key = URLDecoder.decode(pair.substring(0, equals), StandardCharsets.UTF_8);
            if (key.isBlank() || path.contains("{" + variable + "}")) throw new IllegalArgumentException("Cannot migrate query placeholder: " + pair);
            if (!service.has("parameters") || !service.get("parameters").isJsonArray()) throw new IllegalArgumentException("Missing mapping for query placeholder: " + variable);
            JsonObject matched = null;
            for (JsonElement element : service.getAsJsonArray("parameters")) {
                JsonObject parameter = element.getAsJsonObject();
                if (parameter.has("name") && variable.equals(parameter.get("name").getAsString())) {
                    if (matched != null) throw new IllegalArgumentException("Ambiguous query placeholder: " + variable);
                    matched = parameter;
                } else if (parameter.has("name") && key.equals(parameter.get("name").getAsString())) {
                    throw new IllegalArgumentException("Query parameter name already exists: " + key);
                }
            }
            if (matched == null) throw new IllegalArgumentException("Missing mapping for query placeholder: " + variable);
            matched.addProperty("name", key);
            matched.addProperty("location", "QUERY");
            recordMigrationChange("query_variable_migrated", "Query placeholder " + variable + " mapped to " + key);
        }
        if (!fixed.isEmpty()) {
            JsonArray parameters = service.has("parameters") ? service.getAsJsonArray("parameters") : new JsonArray();
            if (!service.has("parameters")) service.add("parameters", parameters);
            for (String pair : fixed) {
                int equals = pair.indexOf('=');
                String key = URLDecoder.decode(equals < 0 ? pair : pair.substring(0, equals), StandardCharsets.UTF_8);
                String value = URLDecoder.decode(equals < 0 ? "" : pair.substring(equals + 1), StandardCharsets.UTF_8);
                if (key.isBlank() || value.isEmpty()) throw new IllegalArgumentException("Cannot represent blank fixed query parameter: " + key);
                for (JsonElement element : parameters) {
                    JsonObject parameter = element.getAsJsonObject();
                    if (parameter.has("name") && key.equals(parameter.get("name").getAsString())
                            && parameter.has("location") && "QUERY".equals(parameter.get("location").getAsString())) {
                        throw new IllegalArgumentException("Fixed query parameter conflicts with existing parameter: " + key);
                    }
                }
                JsonObject parameter = new JsonObject();
                parameter.addProperty("name", key);
                parameter.addProperty("label", key);
                parameter.addProperty("location", "QUERY");
                parameter.addProperty("kind", "STRING");
                parameter.addProperty("position", parameters.size());
                parameter.addProperty("required", true);
                parameter.addProperty("read_only", true);
                parameter.addProperty("multiple_values", false);
                parameter.addProperty("explode", false);
                JsonArray values = new JsonArray();
                values.add(value);
                parameter.add("default", values);
                parameters.add(parameter);
                recordMigrationChange("fixed_query_parameter_migrated", "Migrated fixed query parameter: " + key);
            }
        }
        service.addProperty(field, path);
    }

    private static boolean hasTemplateParameter(JsonObject service, String key) {
        if (!service.has("parameters") || !service.get("parameters").isJsonArray()) return false;
        for (JsonElement element : service.getAsJsonArray("parameters")) {
            JsonObject parameter = element.getAsJsonObject();
            if (parameter.has("name") && key.equals(parameter.get("name").getAsString())
                    && parameter.has("kind") && "TEMPLATE".equals(parameter.get("kind").getAsString())) return true;
        }
        return false;
    }

    static void migrateCompositeQuery(JsonObject service, String path, String key, String encoded) {
        migrateCompositeQuery(service, path, key, encoded, Set.of());
    }

    private static void migrateCompositeQuery(JsonObject service, String path, String key, String encoded, Set<String> cqlStrings) {
        if (key.isBlank() || !service.has("parameters") || !service.get("parameters").isJsonArray())
            throw new IllegalArgumentException("Composite query requires a name and parameter mappings: " + key);
        JsonArray parameters = service.getAsJsonArray("parameters");
        String expression = URLDecoder.decode(encoded, StandardCharsets.UTF_8);
        Matcher variables = Pattern.compile("\\{([^{}]+)}").matcher(expression);
        List<String> names = new ArrayList<>();
        StringBuffer template = new StringBuffer();
        while (variables.find()) {
            List<String> references = new ArrayList<>();
            for (String part : variables.group(1).split(",", -1)) {
                String name = part.trim();
                if (!name.matches("[A-Za-z_][A-Za-z0-9_]*") || names.contains(name) || path.contains("{" + name + "}"))
                    throw new IllegalArgumentException("Unsupported or repeated composite variable: " + name);
                names.add(name);
                references.add("{{." + name + "}}");
            }
            variables.appendReplacement(template, Matcher.quoteReplacement(String.join(",", references)));
        }
        variables.appendTail(template);
        if (names.size() < 1 || template.toString().replaceAll("\\{\\{\\.[A-Za-z_][A-Za-z0-9_]*}}", "").matches(".*[{}].*"))
            throw new IllegalArgumentException("Unsupported composite query expression: " + key);
        JsonArray children = new JsonArray();
        List<JsonObject> consumed = new ArrayList<>();
        boolean required = false;
        int position = Integer.MAX_VALUE;
        for (String name : names) {
            JsonObject found = null;
            for (JsonElement element : parameters) {
                JsonObject parameter = element.getAsJsonObject();
                if (parameter.has("name") && name.equals(parameter.get("name").getAsString())) {
                    if (found != null) throw new IllegalArgumentException("Ambiguous composite parameter: " + name);
                    found = parameter;
                }
            }
            if (found == null) throw new IllegalArgumentException("Missing composite parameter: " + name);
            if (found.has("multiple_values") && found.get("multiple_values").getAsBoolean())
                throw new IllegalArgumentException("Composite child cannot have multiple values: " + name);
            if (found.has("location") && !"QUERY".equals(found.get("location").getAsString()))
                throw new IllegalArgumentException("Composite child is not a query parameter: " + name);
            required |= found.has("required") && found.get("required").getAsBoolean();
            if (found.has("position")) position = Math.min(position, found.get("position").getAsInt());
            JsonObject child = found.deepCopy();
            child.remove("location"); child.remove("explode"); child.remove("multiple_values");
            child.addProperty("position", children.size());
            children.add(child);
            consumed.add(found);
        }
        for (JsonElement element : parameters) {
            JsonObject parameter = element.getAsJsonObject();
            if (!consumed.contains(parameter) && parameter.has("name") && key.equals(parameter.get("name").getAsString()))
                throw new IllegalArgumentException("Composite query conflicts with parameter: " + key);
        }
        JsonArray result = new JsonArray();
        for (JsonElement element : parameters) if (!consumed.contains(element.getAsJsonObject())) result.add(element);
        JsonObject parent = new JsonObject();
        parent.addProperty("name", key); parent.addProperty("label", key); parent.addProperty("kind", "TEMPLATE");
        parent.addProperty("position", position == Integer.MAX_VALUE ? result.size() : position);
        parent.addProperty("location", "QUERY"); parent.addProperty("required", required);
        parent.addProperty("read_only", false); parent.addProperty("explode", false);
        String resultTemplate = template.toString();
        for (String name : cqlStrings) {
            String quoted = "'{{." + name + "}}'";
            if (!resultTemplate.contains(quoted)) throw new IllegalArgumentException("CQL string placeholder was not found: " + name);
            resultTemplate = resultTemplate.replace(quoted, "{{cqlString ." + name + "}}");
        }
        parent.addProperty("template", resultTemplate); parent.add("parameters", children);
        result.add(parent);
        service.add("parameters", result);
        recordMigrationChange("composite_query_migrated", "Migrated composite query parameter: " + key);
    }

    private static void normalizeParameterArray(JsonArray parameters) {
        for (JsonElement element : parameters) {
            if (!element.isJsonObject()) continue;
            JsonObject parameter = element.getAsJsonObject();
            JsonObject original = parameter.deepCopy();
            parameter.remove("property");
            if (parameter.has("kind") && "BOOLEAN".equals(parameter.get("kind").getAsString())) {
                if (parameter.has("multiple_values") && parameter.get("multiple_values").getAsBoolean()) {
                    throw new IllegalArgumentException("Boolean parameter cannot have multiple values: " + parameter.get("name"));
                }
                if (parameter.has("enum")) {
                    Set<Boolean> choices = new LinkedHashSet<>();
                    for (JsonElement value : parameter.getAsJsonArray("enum")) choices.add(parseBooleanValue(value.getAsString()));
                    if (!choices.isEmpty() && choices.size() != 2) throw new IllegalArgumentException("Boolean enum cannot represent a single allowed value: " + parameter.get("name"));
                    parameter.remove("enum");
                }
                if (parameter.has("default")) {
                    JsonArray values = parameter.getAsJsonArray("default");
                    if (values.size() != 1) throw new IllegalArgumentException("Boolean default must contain one value: " + parameter.get("name"));
                    parameter.addProperty("default", parseBooleanValue(values.get(0).getAsString()));
                }
                parameter.remove("multiple_values");
                parameter.remove("pattern");
            }
            if (parameter.has("location") && "PATH".equals(parameter.get("location").getAsString())
                    && (!parameter.has("required") || !parameter.get("required").getAsBoolean())) {
                log.warn("Marking path parameter {} as required for the Gateway", parameter.get("name"));
                recordMigrationChange("path_required", "Marked path parameter as required: " + parameter.get("name"));
                parameter.addProperty("required", true);
            }
            String role = parameter.has("role") ? parameter.get("role").getAsString() : "";
            if ("FORMAT".equals(role) && (!parameter.has("read_only") || !parameter.get("read_only").getAsBoolean()
                    || (parameter.has("multiple_values") && parameter.get("multiple_values").getAsBoolean())
                    || !parameter.has("default") || parameter.getAsJsonArray("default").isEmpty())) {
                log.warn("Exporting parameter {} without FORMAT role: source configuration does not meet Gateway requirements", parameter.get("name"));
                recordMigrationChange("format_role_removed", "FORMAT role incompatible with Gateway: " + parameter.get("name"));
                parameter.remove("role");
                role = "";
            }
            boolean dynamicCoordinate = List.of("LONGITUDE", "LATITUDE").contains(role);
            boolean coordinate = dynamicCoordinate || List.of("MIN_LON", "MAX_LON", "MIN_LAT", "MAX_LAT").contains(role);
            boolean date = List.of("START_DATE", "END_DATE").contains(role);
            boolean numeric = !coordinate && !date && parameter.has("kind") && isNumericKind(parameter.get("kind").getAsString());
            if (numeric) {
                String kind = parameter.get("kind").getAsString();
                if (parameter.has("pattern") && !parameter.get("pattern").getAsString().isBlank())
                    throw new IllegalArgumentException("Numeric pattern requires manual review: " + parameter.get("name"));
                parameter.remove("pattern");
                for (String field : List.of("minimum", "maximum")) {
                    if (parameter.has(field)) parameter.addProperty(field, parseNumericValue(parameter.get(field).getAsString(), kind));
                }
                if (parameter.has("default")) {
                    JsonArray values = new JsonArray();
                    for (JsonElement value : parameter.getAsJsonArray("default")) values.add(parseNumericValue(value.getAsString(), kind));
                    parameter.add("default", values);
                }
            }
            if (!date && !coordinate && parameter.has("pattern")) {
                String pattern = parameter.get("pattern").getAsString();
                if (pattern.equals("YYYYMMDD")) parameter.addProperty("pattern", "^[0-9]{8}$");
                else if (pattern.equals("YYYY-MM-DDThh:mm:ssZ")) parameter.addProperty("pattern", "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$");
            }
            if (coordinate) {
                if (dynamicCoordinate && (!parameter.has("required") || !parameter.get("required").getAsBoolean()
                        || !parameter.has("read_only") || parameter.get("read_only").getAsBoolean()
                        || (parameter.has("explode") && parameter.get("explode").getAsBoolean())
                        || (parameter.has("default") && !parameter.getAsJsonArray("default").isEmpty())
                        || (parameter.has("enum") && !parameter.getAsJsonArray("enum").isEmpty()))) {
                    throw new IllegalArgumentException("DYNAMIC coordinate must be required, editable, single-valued and have no default or enum: " + parameter.get("name"));
                }
                if (parameter.has("multiple_values") && parameter.get("multiple_values").getAsBoolean()) {
                    throw new IllegalArgumentException("Coordinate parameter must be single-valued: " + parameter.get("name"));
                }
                parameter.addProperty("kind", "FLOAT");
                parameter.remove("pattern");
                for (String field : List.of("minimum", "maximum")) {
                    if (parameter.has(field)) parameter.addProperty(field, parseNumericValue(parameter.get(field).getAsString(), "FLOAT"));
                }
                if (parameter.has("default")) {
                    JsonArray values = new JsonArray();
                    for (JsonElement value : parameter.getAsJsonArray("default")) {
                        values.add(new JsonPrimitive(new BigDecimal(value.getAsString())));
                    }
                    parameter.add("default", values);
                }
            } else if (date) {
                parameter.addProperty("kind", "DATETIME");
                parameter.remove("multiple_values");
                if (parameter.has("pattern")) {
                    String pattern = parameter.remove("pattern").getAsString();
                    try {
                        parameter.addProperty("layout", dateTimeLayout(pattern));
                    } catch (IllegalArgumentException e) {
                        throw new IllegalArgumentException("DATETIME parameter " + parameter.get("name") + ": " + e.getMessage(), e);
                    }
                }
                if (parameter.has("enum") && !parameter.getAsJsonArray("enum").isEmpty()) {
                    throw new IllegalArgumentException("DATETIME parameter cannot represent enum values: " + parameter.get("name"));
                }
                parameter.remove("enum");
                if (parameter.has("default")) {
                    JsonArray values = parameter.getAsJsonArray("default");
                    if (values.size() != 1) throw new IllegalArgumentException("DATETIME default must contain one value: " + parameter.get("name"));
                    parameter.addProperty("default", dateTimeDefault(values.get(0).getAsString()));
                }
            }
            if (parameter.has("enum") && parameter.get("enum").isJsonArray()) {
                JsonArray options = new JsonArray();
                for (JsonElement value : parameter.getAsJsonArray("enum")) {
                    if (value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()) {
                        if (value.getAsString().isBlank()) {
                            log.warn("Ignoring blank enum value for parameter {}", parameter.get("name"));
                            recordMigrationChange("enum_value_removed", "Removed blank enum value: " + parameter.get("name"));
                            continue;
                        }
                        JsonObject option = new JsonObject();
                        option.add("value", coordinate ? new JsonPrimitive(new BigDecimal(value.getAsString()))
                                : numeric ? new JsonPrimitive(parseNumericValue(value.getAsString(), parameter.get("kind").getAsString())) : value.deepCopy());
                        options.add(option);
                    } else {
                        options.add(value.deepCopy());
                    }
                }
                if (!options.isEmpty() && parameter.has("default") && parameter.get("default").isJsonArray()) {
                    for (JsonElement value : parameter.getAsJsonArray("default")) {
                        boolean present = false;
                        for (JsonElement option : options) {
                            if (option.isJsonObject() && value.equals(option.getAsJsonObject().get("value"))) {
                                present = true;
                                break;
                            }
                        }
                        if (!present) {
                            JsonObject option = new JsonObject();
                            option.add("value", value.deepCopy());
                            options.add(option);
                            log.warn("Adding a missing default to the allowed values of parameter {}", parameter.get("name"));
                            recordMigrationChange("enum_default_added", "Added missing default to enum: " + parameter.get("name"));
                        }
                    }
                }
                parameter.add("enum", options);
            }
            if (parameter.has("parameters") && parameter.get("parameters").isJsonArray()) {
                normalizeParameterArray(parameter.getAsJsonArray("parameters"));
            }
            java.util.Set<String> fields = new java.util.LinkedHashSet<>(original.keySet());
            fields.addAll(parameter.keySet());
            for (String field : fields) {
                if (!java.util.Objects.equals(original.get(field), parameter.get(field))) {
                    recordMigrationChange("parameter_field_changed", "Parameter " + parameter.get("name") + ", field " + field);
                }
            }
        }
    }

    private static boolean parseBooleanValue(String value) {
        if ("true".equalsIgnoreCase(value)) return true;
        if ("false".equalsIgnoreCase(value)) return false;
        throw new IllegalArgumentException("Invalid boolean value: " + value);
    }

    private static Number parseNumericValue(String value, String kind) {
        try {
            BigDecimal number = new BigDecimal(value.trim());
            if ("INTEGER".equals(kind)) return number.longValueExact();
            double converted = number.doubleValue();
            if (!Double.isFinite(converted) || BigDecimal.valueOf(converted).compareTo(number) != 0)
                throw new ArithmeticException("value is not exactly representable");
            return BigDecimal.valueOf(converted);
        } catch (NumberFormatException | ArithmeticException e) {
            throw new IllegalArgumentException("Numeric value cannot be represented as " + kind);
        }
    }

    static void recordSourceCategory(LinkedEntity reference, Category category) {
        JsonArray events = migrationDebug.get();
        if (events == null) return;
        JsonObject event = new JsonObject();
        event.addProperty("action", "source_category");
        if (reference != null) event.addProperty("source_id", reference.getInstanceId());
        if (category != null) {
            event.addProperty("name", category.getName());
            if (category.getInScheme() != null) event.addProperty("scheme_id", category.getInScheme().getInstanceId());
        }
        events.add(event);
    }

    private static List<String> categoryNames(List<LinkedEntity> refs) {
        List<String> out = new ArrayList<>();
        for (LinkedEntity le : safe(refs)) {
            Category category = le == null || le.getInstanceId() == null ? null
                    : cast(CategoryAPI.retrieveAPI(EntityNames.CATEGORY.name()).retrieve(le.getInstanceId()), Category.class);
            recordSourceCategory(le, category);
            if (category != null && category.getName() != null) out.add(category.getName());
        }
        return out;
    }

    private static List<String> contactPointEmails(List<LinkedEntity> refs) {
        List<String> out = new ArrayList<>();
        for (LinkedEntity le : safe(refs)) {
            if (le == null || le.getInstanceId() == null) continue;
            ContactPoint cp = cast(ContactPointAPI.retrieveAPI(EntityNames.CONTACTPOINT.name()).retrieve(le.getInstanceId()), ContactPoint.class);
            if (cp == null) continue;
            for (String email : safe(cp.getEmail())) {
                if (email != null && !email.isBlank()) out.add(email);
            }
        }
        return out;
    }

    private static List<String> organizationNames(List<LinkedEntity> refs) {
        List<String> out = new ArrayList<>();
        for (LinkedEntity le : safe(refs)) {
            if (le == null || le.getInstanceId() == null) continue;
            Organization org = cast(OrganizationAPI.retrieveAPI(EntityNames.ORGANIZATION.name()).retrieve(le.getInstanceId()), Organization.class);
            if (org == null) continue;
            for (String name : safe(org.getLegalName())) {
                if (name != null && !name.isBlank()) out.add(name);
            }
        }
        return out;
    }

    private static List<Identifier> resolveIdentifiers(List<LinkedEntity> refs) {
        List<Identifier> out = new ArrayList<>();
        for (LinkedEntity le : safe(refs)) {
            Identifier identifier = resolve(le, Identifier.class);
            if (identifier != null && (identifier.getType() == null || !"DDSS-ID".equalsIgnoreCase(identifier.getType().trim()))) {
                out.add(identifier);
            }
        }
        return out;
    }

    /** Last valid PeriodOfTime (as in the original code, the last one wins). */
    private static PeriodOfTime lastPeriod(List<LinkedEntity> refs) {
        PeriodOfTime result = null;
        for (LinkedEntity le : safe(refs)) {
            PeriodOfTime pot = resolve(le, PeriodOfTime.class);
            if (pot != null) result = pot;
        }
        return result;
    }

    /** Last valid Location (as in the original code, the last one wins). */
    private static Location lastLocation(List<LinkedEntity> refs) {
        Location result = null;
        for (LinkedEntity le : safe(refs)) {
            Location loc = resolve(le, Location.class);
            if (loc != null) result = loc;
        }
        return result;
    }

    /** Already resolved and validated Distribution data, shared by all export types. */
    private static final class ResolvedDistribution {
        Distribution distribution;
        WebService webService;
        Operation operation;
        List<Mapping> mappings = new ArrayList<>();
        List<String> webServiceContactEmails = new ArrayList<>();
        String providerName;
        String documentationUri;
        List<String> visibleOn;
        String resolutionError;
    }

    private static JsonObject geographicService(ResolvedDistribution rd, String type) {
        JsonObject service;
        try {
            service = buildOgcService(type, rd.operation.getTemplate(), rd.mappings);
        } catch (IllegalArgumentException e) {
            String detail = type + " distribution " + rd.distribution.getInstanceId() + " requires review: " + e.getMessage();
            recordMigrationChange("distribution_review_required", detail);
            throw new IllegalArgumentException(detail, e);
        }
        if (!rd.webServiceContactEmails.isEmpty()) service.add("contact_points", gson.toJsonTree(rd.webServiceContactEmails));
        if (rd.providerName != null) service.addProperty("provider", rd.providerName);
        if (rd.documentationUri != null) service.addProperty("documentation_uri", rd.documentationUri);
        service.add("visible_on", gson.toJsonTree(visibleOn(rd.mappings, rd.operation.getReturns(), type)));
        recordMigrationChange("distribution_type_selected", "Selected " + type + " for distribution " + rd.distribution.getInstanceId());
        return service;
    }

    private static List<ResolvedDistribution> resolveDistributions(DataProduct dataProduct) {
        List<ResolvedDistribution> out = new ArrayList<>();
        for (LinkedEntity le : safe(dataProduct.getDistribution())) {
            Distribution distribution = resolve(le, Distribution.class);
            if (distribution == null) {
                ResolvedDistribution missing = new ResolvedDistribution();
                missing.distribution = new Distribution();
                if (le != null) missing.distribution.setInstanceId(le.getInstanceId());
                missing.resolutionError = "Source distribution could not be resolved";
                out.add(missing);
                continue;
            }
            try {
            ResolvedDistribution rd = new ResolvedDistribution();
            rd.distribution = distribution;

            rd.webService = resolve(first(distribution.getAccessService()), WebService.class);
            if (rd.webService != null) {
                rd.webServiceContactEmails = contactPointEmails(rd.webService.getContactPoint());
                Organization provider = resolve(rd.webService.getProvider(), Organization.class);
                rd.providerName = provider != null ? first(provider.getLegalName()) : null;
                Documentation documentation = resolve(first(rd.webService.getDocumentation()), Documentation.class);
                rd.documentationUri = documentation != null && documentation.getUri() != null && !documentation.getUri().isBlank()
                        ? documentation.getUri() : null;
                if (documentation != null && documentation.getUri() != null && documentation.getUri().isBlank()) {
                    recordMigrationChange("documentation_uri_removed", "Removed empty documentation URI from distribution " + distribution.getInstanceId());
                }
            }

            for (LinkedEntity operationRef : safe(distribution.getSupportedOperation())) {
                Operation candidate = resolve(operationRef, Operation.class);
                if (candidate == null) continue;
                List<Mapping> candidateMappings = new ArrayList<>();
                for (LinkedEntity mappingRef : safe(candidate.getMapping())) {
                    Mapping mapping = resolve(mappingRef, Mapping.class);
                    if (mapping != null) candidateMappings.add(mapping);
                }
                String candidateType = detectOgcType(candidate.getTemplate(), candidateMappings);
                if (rd.operation == null || (candidateType != null && detectOgcType(rd.operation.getTemplate(), rd.mappings) == null)) {
                    rd.operation = candidate;
                    rd.mappings = candidateMappings;
                } else if (candidateType != null) {
                    throw new IllegalArgumentException("Multiple geographic operations require review for distribution " + distribution.getInstanceId());
                }
            }
            rd.visibleOn = visibleOn(rd.mappings, rd.operation == null ? null : rd.operation.getReturns(), null);
            recordOperationAudit(rd.operation, rd.mappings);
            out.add(rd);
            } catch (IllegalArgumentException e) {
                ResolvedDistribution failed = new ResolvedDistribution();
                failed.distribution = distribution;
                failed.resolutionError = e.getMessage();
                out.add(failed);
            }
        }
        return out;
    }

    static List<String> visibleOn(List<Mapping> mappings, String serviceType) {
        return visibleOn(mappings, null, serviceType);
    }

    static List<String> visibleOn(List<Mapping> mappings, List<String> returns, String serviceType) {
        if (serviceType != null && "WMS".equalsIgnoreCase(serviceType)) return List.of("MAP");
        boolean geographic = serviceType != null && List.of("WMS", "WMTS", "WFS")
                .contains(serviceType.toUpperCase(java.util.Locale.ROOT));
        boolean graph = false;
        boolean table = geographic;
        boolean map = geographic;
        List<String> formats = new ArrayList<>(safe(returns));
        for (Mapping mapping : safe(mappings)) {
            if (mapping == null) continue;
            formats.addAll(safe(mapping.getParamValue()));
            formats.add(mapping.getDefaultValue());
        }
        for (String value : formats) {
            if (value == null) continue;
            String normalized = value.toLowerCase(java.util.Locale.ROOT);
            if (normalized.contains("covjson") || normalized.contains("cov+json")) {
                graph = true;
                map = true;
            }
            if (normalized.contains("geojson") || normalized.contains("geo+json")) {
                table = true;
                map = true;
            }
        }
        List<String> result = new ArrayList<>();
        if (map) result.add("MAP");
        if (table) result.add("TABLE");
        if (graph) result.add("GRAPH");
        return result.isEmpty() ? null : result;
    }

    private static String detectDatasetType(DataProduct dataProduct) {
        String keywords = dataProduct.getKeywords();
        if (keywords != null && keywords.contains("pointclick")) return "DYNAMIC";

        String type = null;
        for (LinkedEntity distLe : safe(dataProduct.getDistribution())) {
            if (distLe == null || distLe.getInstanceId() == null) continue;
            Distribution distribution = cast(
                    DistributionAPI.retrieveAPI(EntityNames.DISTRIBUTION.name()).retrieve(distLe.getInstanceId()),
                    Distribution.class);
            if (distribution == null) continue;

            for (LinkedEntity opLe : safe(distribution.getSupportedOperation())) {
                if (opLe == null || opLe.getInstanceId() == null) continue;
                Operation operation = cast(
                        OperationAPI.retrieveAPI(EntityNames.OPERATION.name()).retrieve(opLe.getInstanceId()),
                        Operation.class);
                if (operation == null || operation.getTemplate() == null) continue;

                String template = operation.getTemplate();
                if (template.contains("WMS")) type = "WMS";
                if (template.contains("WFS")) type = "WFS";
                if (template.contains("WMTS")) type = "WMTS";
            }
        }
        return type != null ? type : "HTTP";
    }

    // =====================================================================
    // Public API
    // =====================================================================

    public static JsonArray getListOfObjects(User user) {

        if (!isAdmin(user)) return null;

        JsonArray list = new JsonArray();

        for (Object object : safe(DataProductAPI.retrieveAPI(EntityNames.DATAPRODUCT.name()).retrieveAllWithStatus(StatusType.PUBLISHED))) {
            DataProduct dataProduct = cast(object, DataProduct.class);
            if (dataProduct == null) continue;
            JsonObject obj = new JsonObject();
            obj.addProperty("instanceid", dataProduct.getInstanceId());
            obj.addProperty("metaid", dataProduct.getMetaId());
            obj.addProperty("type", "Dataset");
            list.add(obj);
        }

        for (Object object : safe(SoftwareApplicationAPI.retrieveAPI(EntityNames.SOFTWAREAPPLICATION.name()).retrieveAllWithStatus(StatusType.PUBLISHED))) {
            SoftwareApplication softwareApplication = cast(object, SoftwareApplication.class);
            if (softwareApplication == null) continue;
            JsonObject obj = new JsonObject();
            obj.addProperty("instanceid", softwareApplication.getInstanceId());
            obj.addProperty("metaid", softwareApplication.getMetaId());
            obj.addProperty("type", "SoftwareApplication");
            list.add(obj);
        }

        for (Object object : safe(SoftwareSourceCodeAPI.retrieveAPI(EntityNames.SOFTWARESOURCECODE.name()).retrieveAllWithStatus(StatusType.PUBLISHED))) {
            SoftwareSourceCode softwareSourceCode = cast(object, SoftwareSourceCode.class);
            if (softwareSourceCode == null) continue;
            JsonObject obj = new JsonObject();
            obj.addProperty("instanceid", softwareSourceCode.getInstanceId());
            obj.addProperty("metaid", softwareSourceCode.getMetaId());
            obj.addProperty("type", "SoftwareSourceCode");
            list.add(obj);
        }

        return list;
    }

    public static JsonObject getDataset(String instance_id, User user) {

        if (!isAdmin(user)) return null;

        JsonObject item = new JsonObject();

        DataProduct dataProduct = cast(
                DataProductAPI.retrieveAPI(EntityNames.DATAPRODUCT.name()).retrieve(instance_id),
                DataProduct.class);
        if (dataProduct == null) return item;

        String type = dataProduct.getKeywords() != null && dataProduct.getKeywords().contains("pointclick") ? "DYNAMIC" : "HTTP";
        recordMigrationChange("dataset_type_selected", "Selected export type " + type);

        // Data shared by all types, already resolved and validated
        List<String> categories = categoryNames(dataProduct.getCategory());
        List<String> contactPoints = contactPointEmails(dataProduct.getContactPoint());
        List<String> providers = organizationNames(dataProduct.getPublisher());
        List<String> keywords = splitKeywords(dataProduct.getKeywords());
        List<Identifier> identifiers = resolveIdentifiers(dataProduct.getIdentifier());
        PeriodOfTime period = lastPeriod(dataProduct.getTemporalExtent());
        Location location = lastLocation(dataProduct.getSpatialExtent());
        List<ResolvedDistribution> resolvedDistributions = resolveDistributions(dataProduct);

        if ("DYNAMIC".equals(type)) {
            DynamicDatasetExport dynamicDatasetExport = new DynamicDatasetExport();
            dynamicDatasetExport.setResourceType("dataset");

            DynamicDatasetExport.Metadata metadata = new DynamicDatasetExport.Metadata();
            metadata.setAccessRight(AccessRightMapper.toEuCode(dataProduct.getAccessRight()));
            metadata.setAccrualPeriodicity(FrequencyMapper.toEuCode(dataProduct.getAccrualPeriodicity()));
            metadata.setCategories(categories);
            metadata.setContactPoints(contactPoints);
            metadata.setCreated(timestamp(dataProduct.getCreated()));
            metadata.setDescription(descriptionOrName(first(dataProduct.getDescription()), first(dataProduct.getTitle())));
            metadata.setKeywords(keywords);
            List<DynamicDatasetExport.PersistentIdentifier> listIdentifiers = new ArrayList<>();
            for (Identifier ide : identifiers) {
                DynamicDatasetExport.PersistentIdentifier pid = new DynamicDatasetExport.PersistentIdentifier();
                pid.setType(ide.getType());
                pid.setValue(ide.getIdentifier());
                listIdentifiers.add(pid);
            }
            metadata.setPersistentIdentifiers(listIdentifiers);
            metadata.setProviders(providers);
            metadata.setQualityAnnotation(dataProduct.getQualityAssurance());
            if (period != null) {
                DynamicDatasetExport.TemporalCoverage gtc = new DynamicDatasetExport.TemporalCoverage();
                gtc.setStart(timestamp(period.getStartDate()));
                gtc.setEnd(timestamp(period.getEndDate()));
                metadata.setTemporalCoverage(gtc);
            }
            if (location != null) metadata.setSpatialCoverage(location.getLocation());
            metadata.setTitle(first(dataProduct.getTitle()));
            metadata.setUpdated(timestamp(dataProduct.getModified()));

            JsonArray distributions = new JsonArray();
            for (ResolvedDistribution rd : resolvedDistributions) {
                Distribution distribution = rd.distribution;
                try {
                if (rd.resolutionError != null) throw new IllegalArgumentException(rd.resolutionError);
                if (distribution.getType() == null) throw new IllegalArgumentException("Source distribution type is missing");
                DynamicDatasetExport.Distribution dd = new DynamicDatasetExport.Distribution();
                dd.setByteSize(parseLong(str(distribution.getByteSize())));
                dd.setDescription(first(distribution.getDescription()));
                dd.setLicense(distribution.getLicence());
                dd.setTitle(first(distribution.getTitle()));
                if(distribution.getType().contains("WEB_SERVICE")) dd.setType("WEB_SERVICE");
                else {
                    dd.setType("DOWNLOADABLE_FILE");
                    DynamicDatasetExport.DownloadableFile downloadableFile = new DynamicDatasetExport.DownloadableFile();
                    downloadableFile.setFormat(migrationFormat(distribution.getFormat()));
                    downloadableFile.setUrl(first(distribution.getDownloadURL()));
                    dd.setDownloadableFile(downloadableFile);
                }

                String geographicType = rd.operation == null ? null : detectOgcType(rd.operation.getTemplate(), rd.mappings);
                if ("WEB_SERVICE".equals(dd.getType()) && geographicType != null) {
                    JsonObject exported = gson.toJsonTree(dd).getAsJsonObject();
                    exported.add("web_service", geographicService(rd, geographicType));
                    distributions.add(exported);
                    continue;
                }
                if ("WEB_SERVICE".equals(dd.getType())) {
                    DynamicDatasetExport.WebService webService1 = new DynamicDatasetExport.WebService();
                    webService1.setContactPoints(rd.webServiceContactEmails);
                    webService1.setFormat(migrationFormat(distribution.getFormat()));
                    webService1.setProvider(rd.providerName);
                    webService1.setType("DYNAMIC");
                    webService1.setDocumentationUri(rd.documentationUri);
                    String[] templateSplit = {templateBase(rd.operation)};
                    if (rd.operation != null) {
                        webService1.setMethod(rd.operation.getMethod());
                        webService1.setTemplateUrl(templateSplit[0]);
                    }
                    if (rd.visibleOn != null) webService1.setVisibleOn(rd.visibleOn);

                    List<DynamicDatasetExport.Parameter> parameters = new ArrayList<>();
                    Mapping longitude = uniqueMapping(rd.mappings, "longitude", "lon");
                    Mapping latitude = uniqueMapping(rd.mappings, "latitude", "lat");
                    if (longitude == null || latitude == null) {
                        throw new IllegalArgumentException("DYNAMIC service requires longitude and latitude mappings");
                    }
                    int position = 0;
                    for (Mapping mapping1 : rd.mappings) {
                        DynamicDatasetExport.Parameter parameter = new DynamicDatasetExport.Parameter();
                        boolean multiple = bool(mapping1.getMultipleValues());
                        parameter.setMultipleValues(multiple);
                        parameter.setExplode(multiple);
                        if(mapping1.getDefaultValue()!=null && !mapping1.getDefaultValue().isBlank()) parameter.setDefaultValues(singletonOrEmpty(mapping1.getDefaultValue()));
                        if(mapping1.getParamValue()!=null && !mapping1.getParamValue().isEmpty()) parameter.setEnumValues(new ArrayList<>(safe(mapping1.getParamValue())));
                        parameter.setLabel(mapping1.getLabel());
                        parameter.setName(mapping1.getVariable());
                        if(mapping1.getValuePattern()!=null && !mapping1.getValuePattern().isBlank()) parameter.setPattern(mapping1.getValuePattern());
                        parameter.setPosition(position);
                        if(mapping1.getProperty()!=null && !mapping1.getProperty().isBlank()) {
                            parameter.setProperty(mapping1.getProperty());
                            if(mapping1.getProperty().contains("encodingFormat")) parameter.setRole("FORMAT");
                            if(mapping1.getProperty().contains("startDate")) parameter.setRole("START_DATE");
                            if(mapping1.getProperty().contains("endDate")) parameter.setRole("END_DATE");
                            if(mapping1.getProperty().contains("west")) parameter.setRole("MIN_LON");
                            if(mapping1.getProperty().contains("east")) parameter.setRole("MAX_LON");
                            if(mapping1.getProperty().contains("south")) parameter.setRole("MIN_LAT");
                            if(mapping1.getProperty().contains("north")) parameter.setRole("MAX_LAT");
                        }
                        if (mapping1 == longitude) parameter.setRole("LONGITUDE");
                        if (mapping1 == latitude) parameter.setRole("LATITUDE");
                        parameter.setRequired(bool(mapping1.getRequired()));
                        parameter.setReadOnly(bool(mapping1.getReadOnlyValue()) ||
                                (mapping1.getProperty() != null && mapping1.getProperty().contains("encodingFormat")));
                        if(isPathParameter(templateSplit[0], mapping1.getVariable()))
                            parameter.setLocation("PATH");
                        else parameter.setLocation("QUERY");
                        parameter.setKind(parameterKind(mapping1));
                        if (isNumericKind(parameterKind(mapping1))) { parameter.setMinimum(nonBlank(mapping1.getMinValue())); parameter.setMaximum(nonBlank(mapping1.getMaxValue())); }
                        parameters.add(parameter);
                        position++;
                    }
                    webService1.setParameters(parameters);
                    dd.setWebService(webService1);
                }
                distributions.add(gson.toJsonTree(dd));
                } catch (IllegalArgumentException e) {
                    distributions.add(placeholderDistribution(first(distribution.getTitle()), first(distribution.getDescription()), distribution.getInstanceId(), e.getMessage()));
                }
            }

            dynamicDatasetExport.setMetadata(metadata);
            item = gson.toJsonTree(dynamicDatasetExport).getAsJsonObject();
            item.getAsJsonObject("metadata").add("distributions", distributions);
        }

        if ("HTTP".equals(type)) {
            HTTPDatasetExport httpDatasetExport = new HTTPDatasetExport();
            httpDatasetExport.setResourceType("dataset");

            HTTPDatasetExport.Metadata metadata = new HTTPDatasetExport.Metadata();
            metadata.setAccessRight(AccessRightMapper.toEuCode(dataProduct.getAccessRight()));
            metadata.setAccrualPeriodicity(FrequencyMapper.toEuCode(dataProduct.getAccrualPeriodicity()));
            metadata.setCategories(categories);
            metadata.setContactPoints(contactPoints);
            metadata.setCreated(timestamp(dataProduct.getCreated()));
            metadata.setDescription(descriptionOrName(first(dataProduct.getDescription()), first(dataProduct.getTitle())));
            metadata.setKeywords(keywords);
            List<HTTPDatasetExport.PersistentIdentifier> listIdentifiers = new ArrayList<>();
            for (Identifier ide : identifiers) {
                HTTPDatasetExport.PersistentIdentifier pid = new HTTPDatasetExport.PersistentIdentifier();
                pid.setType(ide.getType());
                pid.setValue(ide.getIdentifier());
                listIdentifiers.add(pid);
            }
            metadata.setPersistentIdentifiers(listIdentifiers);
            metadata.setProviders(providers);
            metadata.setQualityAnnotation(dataProduct.getQualityAssurance());
            if (period != null) {
                HTTPDatasetExport.TemporalCoverage gtc = new HTTPDatasetExport.TemporalCoverage();
                gtc.setStart(timestamp(period.getStartDate()));
                gtc.setEnd(timestamp(period.getEndDate()));
                metadata.setTemporalCoverage(gtc);
            }
            if (location != null) metadata.setSpatialCoverage(location.getLocation());
            metadata.setTitle(first(dataProduct.getTitle()));
            metadata.setUpdated(timestamp(dataProduct.getModified()));

            JsonArray distributions = new JsonArray();
            for (ResolvedDistribution rd : resolvedDistributions) {
                Distribution distribution = rd.distribution;
                try {
                if (rd.resolutionError != null) throw new IllegalArgumentException(rd.resolutionError);
                if (distribution.getType() == null) throw new IllegalArgumentException("Source distribution type is missing");
                HTTPDatasetExport.Distribution dd = new HTTPDatasetExport.Distribution();
                dd.setByteSize(parseLong(str(distribution.getByteSize())));
                dd.setDescription(first(distribution.getDescription()));
                dd.setLicense(distribution.getLicence());
                dd.setTitle(first(distribution.getTitle()));
                if(distribution.getType().contains("WEB_SERVICE")) dd.setType("WEB_SERVICE");
                else {
                    dd.setType("DOWNLOADABLE_FILE");
                    HTTPDatasetExport.DownloadableFile downloadableFile = new HTTPDatasetExport.DownloadableFile();
                    downloadableFile.setFormat(migrationFormat(distribution.getFormat()));
                    downloadableFile.setUrl(first(distribution.getDownloadURL()));
                    dd.setDownloadableFile(downloadableFile);
                }

                String geographicType = rd.operation == null ? null : detectOgcType(rd.operation.getTemplate(), rd.mappings);
                if ("WEB_SERVICE".equals(dd.getType()) && geographicType != null) {
                    JsonObject exported = gson.toJsonTree(dd).getAsJsonObject();
                    exported.add("web_service", geographicService(rd, geographicType));
                    distributions.add(exported);
                    continue;
                }
                if ("WEB_SERVICE".equals(dd.getType())) {
                    HTTPDatasetExport.WebService webService1 = new HTTPDatasetExport.WebService();
                    webService1.setContactPoints(rd.webServiceContactEmails);
                    webService1.setFormat(migrationFormat(distribution.getFormat()));
                    webService1.setProvider(rd.providerName);
                    webService1.setType("HTTP");
                    webService1.setDocumentationUri(rd.documentationUri);
                    String[] templateSplit = {templateBase(rd.operation)};
                    if (rd.operation != null) {
                        webService1.setMethod(rd.operation.getMethod());
                        webService1.setTemplateUrl(templateSplit[0]);
                    }
                    if (rd.visibleOn != null) webService1.setVisibleOn(rd.visibleOn);

                    List<HTTPDatasetExport.Parameter> parameters = new ArrayList<>();
                    int position = 0;
                    for (Mapping mapping1 : rd.mappings) {
                        HTTPDatasetExport.Parameter parameter = new HTTPDatasetExport.Parameter();
                        boolean multiple = bool(mapping1.getMultipleValues());
                        parameter.setMultipleValues(multiple);
                        parameter.setExplode(multiple);
                        if(mapping1.getDefaultValue()!=null && !mapping1.getDefaultValue().isBlank()) parameter.setDefaultValues(singletonOrEmpty(mapping1.getDefaultValue()));
                        if(mapping1.getParamValue()!=null && !mapping1.getParamValue().isEmpty()) parameter.setEnumValues(new ArrayList<>(safe(mapping1.getParamValue())));
                        parameter.setLabel(mapping1.getLabel());
                        parameter.setName(mapping1.getVariable());
                        if(mapping1.getValuePattern()!=null && !mapping1.getValuePattern().isBlank()) parameter.setPattern(mapping1.getValuePattern());
                        parameter.setPosition(position);
                        if(mapping1.getProperty()!=null && !mapping1.getProperty().isBlank()) {
                            parameter.setProperty(mapping1.getProperty());
                            if(mapping1.getProperty().contains("encodingFormat")) parameter.setRole("FORMAT");
                            if(mapping1.getProperty().contains("startDate")) parameter.setRole("START_DATE");
                            if(mapping1.getProperty().contains("endDate")) parameter.setRole("END_DATE");
                            if(mapping1.getProperty().contains("west")) parameter.setRole("MIN_LON");
                            if(mapping1.getProperty().contains("east")) parameter.setRole("MAX_LON");
                            if(mapping1.getProperty().contains("south")) parameter.setRole("MIN_LAT");
                            if(mapping1.getProperty().contains("north")) parameter.setRole("MAX_LAT");
                        }
                        parameter.setRequired(bool(mapping1.getRequired()));
                        parameter.setReadOnly(bool(mapping1.getReadOnlyValue()) ||
                                (mapping1.getProperty() != null && mapping1.getProperty().contains("encodingFormat")));
                        if(isPathParameter(templateSplit[0], mapping1.getVariable()))
                            parameter.setLocation("PATH");
                        else parameter.setLocation("QUERY");
                        parameter.setKind(parameterKind(mapping1));
                        if (isNumericKind(parameterKind(mapping1))) { parameter.setMinimum(nonBlank(mapping1.getMinValue())); parameter.setMaximum(nonBlank(mapping1.getMaxValue())); }
                        parameters.add(parameter);
                        position++;
                    }
                    webService1.setParameters(parameters);
                    dd.setWebService(webService1);
                }
                distributions.add(gson.toJsonTree(dd));
                } catch (IllegalArgumentException e) {
                    distributions.add(placeholderDistribution(first(distribution.getTitle()), first(distribution.getDescription()), distribution.getInstanceId(), e.getMessage()));
                }
            }

            httpDatasetExport.setMetadata(metadata);
            item = gson.toJsonTree(httpDatasetExport).getAsJsonObject();
            item.getAsJsonObject("metadata").add("distributions", distributions);
        }

        if ("WMS".equals(type)) {
            WMSDatasetExport wmsDatasetExport = new WMSDatasetExport();
            wmsDatasetExport.setResourceType("dataset");

            WMSDatasetExport.Metadata metadata = new WMSDatasetExport.Metadata();
            metadata.setAccessRight(AccessRightMapper.toEuCode(dataProduct.getAccessRight()));
            metadata.setAccrualPeriodicity(FrequencyMapper.toEuCode(dataProduct.getAccrualPeriodicity()));
            metadata.setCategories(categories);
            metadata.setContactPoints(contactPoints);
            metadata.setCreated(timestamp(dataProduct.getCreated()));
            metadata.setDescription(descriptionOrName(first(dataProduct.getDescription()), first(dataProduct.getTitle())));
            metadata.setKeywords(keywords);
            List<WMSDatasetExport.PersistentIdentifier> listIdentifiers = new ArrayList<>();
            for (Identifier ide : identifiers) {
                WMSDatasetExport.PersistentIdentifier pid = new WMSDatasetExport.PersistentIdentifier();
                pid.setType(ide.getType());
                pid.setValue(ide.getIdentifier());
                listIdentifiers.add(pid);
            }
            metadata.setPersistentIdentifiers(listIdentifiers);
            metadata.setProviders(providers);
            metadata.setQualityAnnotation(dataProduct.getQualityAssurance());
            if (period != null) {
                WMSDatasetExport.TemporalCoverage gtc = new WMSDatasetExport.TemporalCoverage();
                gtc.setStart(timestamp(period.getStartDate()));
                gtc.setEnd(timestamp(period.getEndDate()));
                metadata.setTemporalCoverage(gtc);
            }
            if (location != null) metadata.setSpatialCoverage(location.getLocation());
            metadata.setTitle(first(dataProduct.getTitle()));
            metadata.setUpdated(timestamp(dataProduct.getModified()));

            List<WMSDatasetExport.Distribution> distributions = new ArrayList<>();
            for (ResolvedDistribution rd : resolvedDistributions) {
                try {
                Distribution distribution = rd.distribution;
                WMSDatasetExport.Distribution dd = new WMSDatasetExport.Distribution();
                dd.setByteSize(parseLong(str(distribution.getByteSize())));
                dd.setDescription(first(distribution.getDescription()));
                dd.setLicense(distribution.getLicence());
                dd.setTitle(first(distribution.getTitle()));
                if(distribution.getType().contains("WEB_SERVICE")) dd.setType("WEB_SERVICE");
                else {
                    dd.setType("DOWNLOADABLE_FILE");
                    WMSDatasetExport.DownloadableFile downloadableFile = new WMSDatasetExport.DownloadableFile();
                    downloadableFile.setFormat(migrationFormat(distribution.getFormat()));
                    downloadableFile.setUrl(first(distribution.getDownloadURL()));
                    dd.setDownloadableFile(downloadableFile);
                }

                if ("WEB_SERVICE".equals(dd.getType())) {
                    WMSDatasetExport.WebService webService1 = new WMSDatasetExport.WebService();
                    webService1.setContactPoints(rd.webServiceContactEmails);
                    webService1.setFormat(migrationFormat(distribution.getFormat()));
                    webService1.setProvider(rd.providerName);
                    webService1.setType("WMS");
                    webService1.setDocumentationUri(rd.documentationUri);
                    String[] templateSplit = {templateBase(rd.operation)};
                    if (rd.operation != null) {
                        webService1.setCapabilitiesUrl(templateSplit[0]);
                        webService1.setMethod(rd.operation.getMethod());
                        webService1.setTemplateUrl(templateSplit[0]);
                    }
                    Mapping layerMapping = findMapping(rd.mappings, "layers", "layer");
                    List<String> layerNames = mappingChoices(layerMapping, "WMS layers");
                    webService1.setDefaultLayer(mappingDefault(layerMapping, layerNames, "WMS layers"));
                    Mapping styleMapping = findMapping(rd.mappings, "styles", "style");
                    List<String> styles = styleMapping == null ? List.of("") : mappingChoices(styleMapping, "WMS styles");
                    String defaultStyle = styleMapping == null ? "" : mappingDefault(styleMapping, styles, "WMS styles");
                    if (layerNames.size() > 1 && styleMapping != null) {
                        styles = List.of("");
                        defaultStyle = "";
                        recordMigrationChange("styles_ambiguous_default", "WMS layer/style association is ambiguous; using provider default styles for manual review");
                        log.warn("Using provider default styles for WMS distribution {} due to ambiguous layer/style mappings", rd.distribution.getInstanceId());
                    }
                    List<WMSDatasetExport.Layer> layers = new ArrayList<>();
                    for (String name : layerNames) {
                        WMSDatasetExport.Layer layer = new WMSDatasetExport.Layer();
                        layer.setName(name);
                        layer.setStyles(styles);
                        layer.setDefaultStyle(defaultStyle);
                        layers.add(layer);
                    }
                    webService1.setLayers(layers);
                    Mapping transparency = findMapping(rd.mappings, "transparent");
                    webService1.setTransparencyEditable(transparency != null && !bool(transparency.getReadOnlyValue()));
                    webService1.setDefaultTransparency(transparency != null && bool(transparency.getDefaultValue()));
                    if (rd.visibleOn != null) webService1.setVisibleOn(rd.visibleOn);

                    List<WMSDatasetExport.Parameter> mapParameters = new ArrayList<>();
                    int position = 0;
                    for (Mapping mapping1 : rd.mappings) {
                        if (isOgcMapReservedParameter(mapping1.getVariable(), false)) continue;
                        WMSDatasetExport.Parameter parameter = new WMSDatasetExport.Parameter();
                        boolean multiple = bool(mapping1.getMultipleValues());
                        parameter.setMultipleValues(multiple);
                        parameter.setExplode(multiple);
                        if(mapping1.getDefaultValue()!=null && !mapping1.getDefaultValue().isBlank()) parameter.setDefaultValues(singletonOrEmpty(mapping1.getDefaultValue()));
                        if(mapping1.getParamValue()!=null && !mapping1.getParamValue().isEmpty()) parameter.setEnumValues(new ArrayList<>(safe(mapping1.getParamValue())));
                        parameter.setLabel(mapping1.getLabel());
                        parameter.setName(mapping1.getVariable());
                        if(mapping1.getValuePattern()!=null && !mapping1.getValuePattern().isBlank()) parameter.setPattern(mapping1.getValuePattern());
                        parameter.setPosition(position);
                        if(mapping1.getProperty()!=null && !mapping1.getProperty().isBlank()) {
                            parameter.setProperty(mapping1.getProperty());
                            if(mapping1.getProperty().contains("encodingFormat")) parameter.setRole("FORMAT");
                            if(mapping1.getProperty().contains("startDate")) parameter.setRole("START_DATE");
                            if(mapping1.getProperty().contains("endDate")) parameter.setRole("END_DATE");
                            if(mapping1.getProperty().contains("west")) parameter.setRole("MIN_LON");
                            if(mapping1.getProperty().contains("east")) parameter.setRole("MAX_LON");
                            if(mapping1.getProperty().contains("south")) parameter.setRole("MIN_LAT");
                            if(mapping1.getProperty().contains("north")) parameter.setRole("MAX_LAT");
                        }
                        parameter.setRequired(bool(mapping1.getRequired()));
                        parameter.setReadOnly(bool(mapping1.getReadOnlyValue()) ||
                                (mapping1.getProperty() != null && mapping1.getProperty().contains("encodingFormat")));
                        if(isPathParameter(templateSplit[0], mapping1.getVariable()))
                            parameter.setLocation("PATH");
                        else parameter.setLocation("QUERY");
                        parameter.setKind(parameterKind(mapping1));
                        if (isNumericKind(parameterKind(mapping1))) { parameter.setMinimum(nonBlank(mapping1.getMinValue())); parameter.setMaximum(nonBlank(mapping1.getMaxValue())); }
                        mapParameters.add(parameter);
                        position++;
                    }
                    webService1.setGetMapParameters(mapParameters);
                    webService1.setGetFeatureInfoParameters(new ArrayList<>());
                    dd.setWebService(webService1);
                }
                distributions.add(dd);
                } catch (IllegalArgumentException e) {
                    recordMigrationChange("distribution_incomplete", "WMS distribution retained for review " + rd.distribution.getInstanceId() + ": " + e.getMessage());
                    log.warn("Retaining WMS distribution for review {}: {}", rd.distribution.getInstanceId(), e.getMessage());
                    WMSDatasetExport.Distribution basic = new WMSDatasetExport.Distribution();
                    basic.setType("WEB_SERVICE");
                    basic.setTitle(first(rd.distribution.getTitle()));
                    basic.setDescription(first(rd.distribution.getDescription()));
                    basic.setLicense(rd.distribution.getLicence());
                    basic.setByteSize(parseLong(str(rd.distribution.getByteSize())));
                    WMSDatasetExport.WebService webService = new WMSDatasetExport.WebService();
                    webService.setType("HTTP");
                    webService.setTemplateUrl(templateBase(rd.operation));
                    webService.setMethod(rd.operation.getMethod());
                    webService.setFormat(migrationFormat(rd.distribution.getFormat()));
                    webService.setContactPoints(rd.webServiceContactEmails);
                    webService.setProvider(rd.providerName);
                    webService.setDocumentationUri(rd.documentationUri);
                    basic.setWebService(webService);
                    distributions.add(basic);
                }
            }
            metadata.setDistributions(distributions);

            wmsDatasetExport.setMetadata(metadata);
            item = gson.toJsonTree(wmsDatasetExport).getAsJsonObject();
        }

        if ("WMTS".equals(type)) {
            WMTSDatasetExport wmtsDatasetExport = new WMTSDatasetExport();
            wmtsDatasetExport.setResourceType("dataset");

            WMTSDatasetExport.Metadata metadata = new WMTSDatasetExport.Metadata();
            metadata.setAccessRight(AccessRightMapper.toEuCode(dataProduct.getAccessRight()));
            metadata.setAccrualPeriodicity(FrequencyMapper.toEuCode(dataProduct.getAccrualPeriodicity()));
            metadata.setCategories(categories);
            metadata.setContactPoints(contactPoints);
            metadata.setCreated(timestamp(dataProduct.getCreated()));
            metadata.setDescription(descriptionOrName(first(dataProduct.getDescription()), first(dataProduct.getTitle())));
            metadata.setKeywords(keywords);
            List<WMTSDatasetExport.PersistentIdentifier> listIdentifiers = new ArrayList<>();
            for (Identifier ide : identifiers) {
                WMTSDatasetExport.PersistentIdentifier pid = new WMTSDatasetExport.PersistentIdentifier();
                pid.setType(ide.getType());
                pid.setValue(ide.getIdentifier());
                listIdentifiers.add(pid);
            }
            metadata.setPersistentIdentifiers(listIdentifiers);
            metadata.setProviders(providers);
            metadata.setQualityAnnotation(dataProduct.getQualityAssurance());
            if (period != null) {
                WMTSDatasetExport.TemporalCoverage gtc = new WMTSDatasetExport.TemporalCoverage();
                gtc.setStart(timestamp(period.getStartDate()));
                gtc.setEnd(timestamp(period.getEndDate()));
                metadata.setTemporalCoverage(gtc);
            }
            if (location != null) metadata.setSpatialCoverage(location.getLocation());
            metadata.setTitle(first(dataProduct.getTitle()));
            metadata.setUpdated(timestamp(dataProduct.getModified()));

            List<WMTSDatasetExport.Distribution> distributions = new ArrayList<>();
            for (ResolvedDistribution rd : resolvedDistributions) {
                try {
                Distribution distribution = rd.distribution;
                WMTSDatasetExport.Distribution dd = new WMTSDatasetExport.Distribution();
                dd.setByteSize(parseLong(str(distribution.getByteSize())));
                dd.setDescription(first(distribution.getDescription()));
                dd.setLicense(distribution.getLicence());
                dd.setTitle(first(distribution.getTitle()));
                if(distribution.getType().contains("WEB_SERVICE")) dd.setType("WEB_SERVICE");
                else {
                    dd.setType("DOWNLOADABLE_FILE");
                    WMTSDatasetExport.DownloadableFile downloadableFile = new WMTSDatasetExport.DownloadableFile();
                    downloadableFile.setFormat(migrationFormat(distribution.getFormat()));
                    downloadableFile.setUrl(first(distribution.getDownloadURL()));
                    dd.setDownloadableFile(downloadableFile);
                }

                if ("WEB_SERVICE".equals(dd.getType())) {
                    WMTSDatasetExport.WebService webService1 = new WMTSDatasetExport.WebService();
                    webService1.setContactPoints(rd.webServiceContactEmails);
                    webService1.setFormat(migrationFormat(distribution.getFormat()));
                    webService1.setProvider(rd.providerName);
                    webService1.setType("WMTS");
                    webService1.setDocumentationUri(rd.documentationUri);
                    String[] templateSplit = {templateBase(rd.operation)};
                    if (rd.operation != null) {
                        webService1.setCapabilitiesUrl(templateSplit[0]);
                        webService1.setMethod(rd.operation.getMethod());
                        webService1.setTemplateUrl(templateSplit[0]);
                    }
                    Mapping layerMapping = findMapping(rd.mappings, "layer");
                    List<String> layerNames = mappingChoices(layerMapping, "WMTS layers");
                    webService1.setDefaultLayer(mappingDefault(layerMapping, layerNames, "WMTS layers"));
                    Mapping styleMapping = findMapping(rd.mappings, "style");
                    List<String> styles = styleMapping == null ? null : mappingChoices(styleMapping, "WMTS styles");
                    String defaultStyle = styleMapping == null ? null : mappingDefault(styleMapping, styles, "WMTS styles");
                    if (layerNames.size() > 1 && styleMapping != null) {
                        styles = null;
                        defaultStyle = null;
                        recordMigrationChange("styles_ambiguous_default", "WMTS layer/style association is ambiguous; using provider default styles for manual review");
                        log.warn("Using provider default styles for WMTS distribution {} due to ambiguous layer/style mappings", rd.distribution.getInstanceId());
                    }
                    List<WMTSDatasetExport.Layer> layers = new ArrayList<>();
                    for (String name : layerNames) {
                        WMTSDatasetExport.Layer layer = new WMTSDatasetExport.Layer();
                        layer.setName(name);
                        layer.setStyles(styles);
                        layer.setDefaultStyle(defaultStyle);
                        layers.add(layer);
                    }
                    webService1.setLayers(layers);
                    if (rd.visibleOn != null) webService1.setVisibleOn(rd.visibleOn);

                    List<WMTSDatasetExport.Parameter> mapParameters = new ArrayList<>();
                    int position = 0;
                    for (Mapping mapping1 : rd.mappings) {
                        if (isOgcMapReservedParameter(mapping1.getVariable(), true)) continue;
                        WMTSDatasetExport.Parameter parameter = new WMTSDatasetExport.Parameter();
                        boolean multiple = bool(mapping1.getMultipleValues());
                        parameter.setMultipleValues(multiple);
                        parameter.setExplode(multiple);
                        if(mapping1.getDefaultValue()!=null && !mapping1.getDefaultValue().isBlank()) parameter.setDefaultValues(singletonOrEmpty(mapping1.getDefaultValue()));
                        if(mapping1.getParamValue()!=null && !mapping1.getParamValue().isEmpty()) parameter.setEnumValues(new ArrayList<>(safe(mapping1.getParamValue())));
                        parameter.setLabel(mapping1.getLabel());
                        parameter.setName(mapping1.getVariable());
                        if(mapping1.getValuePattern()!=null && !mapping1.getValuePattern().isBlank()) parameter.setPattern(mapping1.getValuePattern());
                        parameter.setPosition(position);
                        if(mapping1.getProperty()!=null && !mapping1.getProperty().isBlank()) {
                            parameter.setProperty(mapping1.getProperty());
                            if(mapping1.getProperty().contains("encodingFormat")) parameter.setRole("FORMAT");
                            if(mapping1.getProperty().contains("startDate")) parameter.setRole("START_DATE");
                            if(mapping1.getProperty().contains("endDate")) parameter.setRole("END_DATE");
                            if(mapping1.getProperty().contains("west")) parameter.setRole("MIN_LON");
                            if(mapping1.getProperty().contains("east")) parameter.setRole("MAX_LON");
                            if(mapping1.getProperty().contains("south")) parameter.setRole("MIN_LAT");
                            if(mapping1.getProperty().contains("north")) parameter.setRole("MAX_LAT");
                        }
                        parameter.setRequired(bool(mapping1.getRequired()));
                        parameter.setReadOnly(bool(mapping1.getReadOnlyValue()) ||
                                (mapping1.getProperty() != null && mapping1.getProperty().contains("encodingFormat")));
                        if(isPathParameter(templateSplit[0], mapping1.getVariable()))
                            parameter.setLocation("PATH");
                        else parameter.setLocation("QUERY");
                        parameter.setKind(parameterKind(mapping1));
                        if (isNumericKind(parameterKind(mapping1))) { parameter.setMinimum(nonBlank(mapping1.getMinValue())); parameter.setMaximum(nonBlank(mapping1.getMaxValue())); }
                        mapParameters.add(parameter);
                        position++;
                    }
                    webService1.setGetTileParameters(mapParameters);
                    webService1.setGetFeatureInfoParameters(new ArrayList<>());
                    dd.setWebService(webService1);
                }
                distributions.add(dd);
                } catch (IllegalArgumentException e) {
                    recordMigrationChange("distribution_incomplete", "WMTS distribution retained for review " + rd.distribution.getInstanceId() + ": " + e.getMessage());
                    log.warn("Retaining WMTS distribution for review {}: {}", rd.distribution.getInstanceId(), e.getMessage());
                    WMTSDatasetExport.Distribution basic = new WMTSDatasetExport.Distribution();
                    basic.setType("WEB_SERVICE");
                    basic.setTitle(first(rd.distribution.getTitle()));
                    basic.setDescription(first(rd.distribution.getDescription()));
                    basic.setLicense(rd.distribution.getLicence());
                    basic.setByteSize(parseLong(str(rd.distribution.getByteSize())));
                    WMTSDatasetExport.WebService webService = new WMTSDatasetExport.WebService();
                    webService.setType("HTTP");
                    webService.setTemplateUrl(templateBase(rd.operation));
                    webService.setMethod(rd.operation.getMethod());
                    webService.setFormat(migrationFormat(rd.distribution.getFormat()));
                    webService.setContactPoints(rd.webServiceContactEmails);
                    webService.setProvider(rd.providerName);
                    webService.setDocumentationUri(rd.documentationUri);
                    basic.setWebService(webService);
                    distributions.add(basic);
                }
            }
            metadata.setDistributions(distributions);

            wmtsDatasetExport.setMetadata(metadata);
            item = gson.toJsonTree(wmtsDatasetExport).getAsJsonObject();
        }

        if ("WFS".equals(type)) {
            WFSDatasetExport wfsDatasetExport = new WFSDatasetExport();
            wfsDatasetExport.setResourceType("dataset");

            WFSDatasetExport.Metadata metadata = new WFSDatasetExport.Metadata();
            metadata.setAccessRight(AccessRightMapper.toEuCode(dataProduct.getAccessRight()));
            metadata.setAccrualPeriodicity(FrequencyMapper.toEuCode(dataProduct.getAccrualPeriodicity()));
            metadata.setCategories(categories);
            metadata.setContactPoints(contactPoints);
            metadata.setCreated(timestamp(dataProduct.getCreated()));
            metadata.setDescription(descriptionOrName(first(dataProduct.getDescription()), first(dataProduct.getTitle())));
            metadata.setKeywords(keywords);
            List<WFSDatasetExport.PersistentIdentifier> listIdentifiers = new ArrayList<>();
            for (Identifier ide : identifiers) {
                WFSDatasetExport.PersistentIdentifier pid = new WFSDatasetExport.PersistentIdentifier();
                pid.setType(ide.getType());
                pid.setValue(ide.getIdentifier());
                listIdentifiers.add(pid);
            }
            metadata.setPersistentIdentifiers(listIdentifiers);
            metadata.setProviders(providers);
            metadata.setQualityAnnotation(dataProduct.getQualityAssurance());
            if (period != null) {
                WFSDatasetExport.TemporalCoverage gtc = new WFSDatasetExport.TemporalCoverage();
                gtc.setStart(timestamp(period.getStartDate()));
                gtc.setEnd(timestamp(period.getEndDate()));
                metadata.setTemporalCoverage(gtc);
            }
            if (location != null) metadata.setSpatialCoverage(location.getLocation());
            metadata.setTitle(first(dataProduct.getTitle()));
            metadata.setUpdated(timestamp(dataProduct.getModified()));

            List<WFSDatasetExport.Distribution> distributions = new ArrayList<>();
            for (ResolvedDistribution rd : resolvedDistributions) {
                try {
                Distribution distribution = rd.distribution;
                WFSDatasetExport.Distribution dd = new WFSDatasetExport.Distribution();
                dd.setByteSize(parseLong(str(distribution.getByteSize())));
                dd.setDescription(first(distribution.getDescription()));
                dd.setLicense(distribution.getLicence());
                dd.setTitle(first(distribution.getTitle()));
                if(distribution.getType().contains("WEB_SERVICE")) dd.setType("WEB_SERVICE");
                else {
                    dd.setType("DOWNLOADABLE_FILE");
                    WFSDatasetExport.DownloadableFile downloadableFile = new WFSDatasetExport.DownloadableFile();
                    downloadableFile.setFormat(migrationFormat(distribution.getFormat()));
                    downloadableFile.setUrl(first(distribution.getDownloadURL()));
                    dd.setDownloadableFile(downloadableFile);
                }

                if ("WEB_SERVICE".equals(dd.getType())) {
                    WFSDatasetExport.WebService webService1 = new WFSDatasetExport.WebService();
                    webService1.setContactPoints(rd.webServiceContactEmails);
                    webService1.setFormat(migrationFormat(distribution.getFormat()));
                    webService1.setProvider(rd.providerName);
                    webService1.setType("WFS"); // was "WMS" in the original code
                    webService1.setDocumentationUri(rd.documentationUri);
                    String[] templateSplit = {templateBase(rd.operation)};
                    if (rd.operation != null) {
                        webService1.setMethod(rd.operation.getMethod());
                        webService1.setTemplateUrl(templateSplit[0]);
                        webService1.setGetFeatureTemplateUrl(templateSplit[0]);
                    }
                    webService1.setVersion("2.0.0");
                    recordMigrationChange("wfs_version_set", "WFS version set to 2.0.0");
                    Mapping featureMapping = findMapping(rd.mappings, "typenames", "typename");
                    List<String> featureTypes = mappingChoices(featureMapping, "feature_types");
                    webService1.setFeatureTypes(featureTypes);
                    webService1.setDefaultFeatureType(mappingDefault(featureMapping, featureTypes, "feature_types"));
                    Mapping formatMapping = findMapping(rd.mappings, "outputformat");
                    List<String> outputFormats = mappingChoices(formatMapping, "output_formats");
                    webService1.setOutputFormats(outputFormats);
                    webService1.setDefaultOutputFormat(mappingDefault(formatMapping, outputFormats, "output_formats"));
                    Mapping limitMapping = findMapping(rd.mappings, "count", "maxfeatures");
                    webService1.setResultLimitEditable(limitMapping != null && !bool(limitMapping.getReadOnlyValue()));
                    if (limitMapping != null && limitMapping.getDefaultValue() != null && !limitMapping.getDefaultValue().isBlank()) {
                        webService1.setResultLimit(Long.valueOf(limitMapping.getDefaultValue().trim()));
                    }
                    if (rd.visibleOn != null) webService1.setVisibleOn(rd.visibleOn);

                    List<WFSDatasetExport.Parameter> mapParameters = new ArrayList<>();
                    int position = 0;
                    for (Mapping mapping1 : rd.mappings) {
                        if (isWfsReservedParameter(mapping1.getVariable())) continue;
                        WFSDatasetExport.Parameter parameter = new WFSDatasetExport.Parameter();
                        boolean multiple = bool(mapping1.getMultipleValues());
                        parameter.setMultipleValues(multiple);
                        parameter.setExplode(multiple);
                        if(mapping1.getDefaultValue()!=null && !mapping1.getDefaultValue().isBlank()) parameter.setDefaultValues(singletonOrEmpty(mapping1.getDefaultValue()));
                        if(mapping1.getParamValue()!=null && !mapping1.getParamValue().isEmpty()) parameter.setEnumValues(new ArrayList<>(safe(mapping1.getParamValue())));
                        parameter.setLabel(mapping1.getLabel());
                        parameter.setName(mapping1.getVariable());
                        if(mapping1.getValuePattern()!=null && !mapping1.getValuePattern().isBlank()) parameter.setPattern(mapping1.getValuePattern());
                        parameter.setPosition(position);
                        if(mapping1.getProperty()!=null && !mapping1.getProperty().isBlank()) {
                            parameter.setProperty(mapping1.getProperty());
                            if(mapping1.getProperty().contains("encodingFormat")) parameter.setRole("FORMAT");
                            if(mapping1.getProperty().contains("startDate")) parameter.setRole("START_DATE");
                            if(mapping1.getProperty().contains("endDate")) parameter.setRole("END_DATE");
                            if(mapping1.getProperty().contains("west")) parameter.setRole("MIN_LON");
                            if(mapping1.getProperty().contains("east")) parameter.setRole("MAX_LON");
                            if(mapping1.getProperty().contains("south")) parameter.setRole("MIN_LAT");
                            if(mapping1.getProperty().contains("north")) parameter.setRole("MAX_LAT");
                        }
                        parameter.setRequired(bool(mapping1.getRequired()));
                        parameter.setReadOnly(bool(mapping1.getReadOnlyValue()) ||
                                (mapping1.getProperty() != null && mapping1.getProperty().contains("encodingFormat")));
                        if(isPathParameter(templateSplit[0], mapping1.getVariable()))
                            parameter.setLocation("PATH");
                        else parameter.setLocation("QUERY");
                        parameter.setKind(parameterKind(mapping1));
                        if (isNumericKind(parameterKind(mapping1))) { parameter.setMinimum(nonBlank(mapping1.getMinValue())); parameter.setMaximum(nonBlank(mapping1.getMaxValue())); }
                        mapParameters.add(parameter);
                        position++;
                    }
                    webService1.setParameters(mapParameters);
                    dd.setWebService(webService1);
                }
                distributions.add(dd);
                } catch (IllegalArgumentException e) {
                    recordMigrationChange("distribution_incomplete", "WFS distribution retained for review " + rd.distribution.getInstanceId() + ": " + e.getMessage());
                    log.warn("Retaining WFS distribution for review {}: {}", rd.distribution.getInstanceId(), e.getMessage());
                    WFSDatasetExport.Distribution basic = new WFSDatasetExport.Distribution();
                    basic.setType("WEB_SERVICE");
                    basic.setTitle(first(rd.distribution.getTitle()));
                    basic.setDescription(first(rd.distribution.getDescription()));
                    basic.setLicense(rd.distribution.getLicence());
                    basic.setByteSize(parseLong(str(rd.distribution.getByteSize())));
                    WFSDatasetExport.WebService webService = new WFSDatasetExport.WebService();
                    webService.setType("HTTP");
                    webService.setTemplateUrl(templateBase(rd.operation));
                    webService.setMethod(rd.operation.getMethod());
                    webService.setFormat(migrationFormat(rd.distribution.getFormat()));
                    webService.setContactPoints(rd.webServiceContactEmails);
                    webService.setProvider(rd.providerName);
                    webService.setDocumentationUri(rd.documentationUri);
                    basic.setWebService(webService);
                    distributions.add(basic);
                }
            }
            metadata.setDistributions(distributions);

            wfsDatasetExport.setMetadata(metadata);
            item = gson.toJsonTree(wfsDatasetExport).getAsJsonObject();
        }

        normalizeDraftParameters(item, true);
        if (!item.has("metadata") || !item.getAsJsonObject("metadata").has("distributions") ||
                item.getAsJsonObject("metadata").getAsJsonArray("distributions").isEmpty()) {
            throw new IllegalArgumentException("No usable distributions remain for dataset");
        }
        return item;
    }

    public static JsonObject getSoftwareApplication(String instance_id, User user) {

        if (!isAdmin(user)) return null;

        JsonObject item = new JsonObject();

        SoftwareApplication softwareApplication = cast(
                SoftwareApplicationAPI.retrieveAPI(EntityNames.SOFTWAREAPPLICATION.name()).retrieve(instance_id),
                SoftwareApplication.class);
        if (softwareApplication == null) return item;

        SoftwareApplicationExport softwareApplicationExport = new SoftwareApplicationExport();
        softwareApplicationExport.setResourceType("software-application");

        SoftwareApplicationExport.Metadata metadata = new SoftwareApplicationExport.Metadata();
        // TODO: creators should come from the relevant author/publisher field.
        metadata.setCategories(categoryNames(softwareApplication.getCategory()));
        metadata.setContactPoints(contactPointEmails(softwareApplication.getContactPoint()));
        metadata.setCreators(organizationNames(softwareApplication.getContactPoint()));
        metadata.setDescription(descriptionOrName(softwareApplication.getDescription(), softwareApplication.getName()));
        metadata.setDownloadUrl(softwareApplication.getDownloadURL());
        List<SoftwareApplicationExport.Identifier> identifiers = new ArrayList<>();
        for (Identifier identifier : resolveIdentifiers(softwareApplication.getIdentifier())) {
            SoftwareApplicationExport.Identifier identifier1 = new SoftwareApplicationExport.Identifier();
            identifier1.setType(identifier.getType());
            identifier1.setValue(identifier.getIdentifier());
            identifiers.add(identifier1);
        }
        metadata.setIdentifiers(identifiers);
        metadata.setKeywords(splitKeywords(softwareApplication.getKeywords()));
        metadata.setLicense(softwareApplication.getLicenseURL());
        metadata.setMainEntityOfPage(softwareApplication.getMainEntityOfPage());
        metadata.setName(softwareApplication.getName());
        metadata.setOperatingSystem(first(softwareApplication.getOperatingSystem()));
        metadata.setRequirements(softwareApplication.getRequirements());
        metadata.setVersion(softwareApplication.getVersion());

        softwareApplicationExport.setMetadata(metadata);

        item = gson.toJsonTree(softwareApplicationExport).getAsJsonObject();

        return item;
    }

    public static JsonObject getSoftwareSourceCode(String instance_id, User user) {

        if (!isAdmin(user)) return null;

        JsonObject item = new JsonObject();

        SoftwareSourceCode softwareSourceCode = cast(
                SoftwareSourceCodeAPI.retrieveAPI(EntityNames.SOFTWARESOURCECODE.name()).retrieve(instance_id),
                SoftwareSourceCode.class);
        if (softwareSourceCode == null) return item;

        SoftwareSourceCodeExport softwareSourceCodeExport = new SoftwareSourceCodeExport();
        softwareSourceCodeExport.setResourceType("software-source-code");

        SoftwareSourceCodeExport.Metadata metadata = new SoftwareSourceCodeExport.Metadata();
        // TODO: creators should come from the relevant author/publisher field.
        metadata.setCategories(categoryNames(softwareSourceCode.getCategory()));
        metadata.setContactPoints(contactPointEmails(softwareSourceCode.getContactPoint()));
        metadata.setCreators(organizationNames(softwareSourceCode.getContactPoint()));
        metadata.setDescription(descriptionOrName(softwareSourceCode.getDescription(), softwareSourceCode.getName()));
        metadata.setRuntimePlatform(softwareSourceCode.getRuntimePlatform());
        metadata.setSoftwareRequirements(softwareSourceCode.getSoftwareRequirements());
        List<SoftwareSourceCodeExport.Identifier> identifiers = new ArrayList<>();
        for (Identifier identifier : resolveIdentifiers(softwareSourceCode.getIdentifier())) {
            SoftwareSourceCodeExport.Identifier identifier1 = new SoftwareSourceCodeExport.Identifier();
            identifier1.setType(identifier.getType());
            identifier1.setValue(identifier.getIdentifier());
            identifiers.add(identifier1);
        }
        metadata.setIdentifiers(identifiers);
        metadata.setKeywords(splitKeywords(softwareSourceCode.getKeywords()));
        metadata.setLicense(softwareSourceCode.getLicenseURL());
        metadata.setMainEntityOfPage(softwareSourceCode.getMainEntityofPage());
        metadata.setName(softwareSourceCode.getName());
        metadata.setProgrammingLanguage(first(softwareSourceCode.getProgrammingLanguage()));
        metadata.setRepository(softwareSourceCode.getCodeRepository());
        metadata.setVersion(softwareSourceCode.getVersion());

        softwareSourceCodeExport.setMetadata(metadata);

        item = gson.toJsonTree(softwareSourceCodeExport).getAsJsonObject();

        return item;
    }
}
