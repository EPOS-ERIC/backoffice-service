package org.epos.backoffice.api.util;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Lossless lexical view of a source URI template. This is not a full RFC 6570 parser. */
final class SourceTemplateModel {
    private static final Pattern EXPRESSION = Pattern.compile("\\{([^{}]*)}");
    private final String source;
    private final List<Expression> expressions;

    record Expression(int start, int end, String operator, String body) {
        boolean isQueryExpansion() { return operator.equals("?") || operator.equals("&"); }

        List<String> auditVariables() {
            List<String> names = new ArrayList<>();
            for (String part : body.split(",", -1)) {
                String name = part.trim();
                if (!name.matches("[A-Za-z_][A-Za-z0-9_]*")) return null;
                names.add(name);
            }
            return names;
        }
    }

    SourceTemplateModel(String source) {
        this.source = source;
        List<Expression> parsed = new ArrayList<>();
        Matcher matcher = EXPRESSION.matcher(source);
        while (matcher.find()) {
            String body = matcher.group(1);
            String operator = "";
            if (body.startsWith("?") || body.startsWith("&")) {
                operator = body.substring(0, 1);
                body = body.substring(1);
            }
            parsed.add(new Expression(matcher.start(), matcher.end(), operator, body));
        }
        this.expressions = List.copyOf(parsed);
    }

    List<Expression> expressions() { return expressions; }

    /** Retain the query expansion as a continuation while preserving all literal text. */
    String forHttpExport() {
        StringBuilder result = new StringBuilder();
        int cursor = 0;
        for (Expression expression : expressions) {
            if (!expression.isQueryExpansion()) continue;
            result.append(source, cursor, expression.start());
            if (!source.substring(0, expression.start()).contains("?")) result.append('?');
            result.append("{&").append(expression.body()).append('}');
            cursor = expression.end();
        }
        return result.append(source, cursor, source.length()).toString();
    }

    /** Remove query expansions only; OGC mapping code processes their variables separately. */
    String withoutQueryExpansions() {
        StringBuilder result = new StringBuilder();
        int cursor = 0;
        for (Expression expression : expressions) {
            if (!expression.isQueryExpansion()) continue;
            result.append(source, cursor, expression.start());
            cursor = expression.end();
        }
        return result.append(source, cursor, source.length()).toString();
    }
}
