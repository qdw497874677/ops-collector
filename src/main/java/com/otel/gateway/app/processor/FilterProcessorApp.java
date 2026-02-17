package com.otel.gateway.app.processor;

import com.otel.gateway.app.service.IProcessor;
import com.otel.gateway.config.GatewayProperties;
import com.otel.gateway.domain.model.DataPoint;
import reactor.core.publisher.Flux;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 过滤处理器
 * COLA: App层实现类
 *
 * <p>该处理器基于给定的断言(Predicate)过滤数据流中的数据点。只有满足断言条件的数据点才会被传递到下游。</p>
 *
 * <h2>功能特性</h2>
 * <ul>
 *   <li>支持任意自定义过滤条件</li>
 *   <li>基于Predicate函数式接口实现灵活过滤</li>
 *   <li>支持通过配置构造</li>
 *   <li>保持响应式流的非阻塞特性</li>
 *   <li>支持背压处理</li>
 * </ul>
 *
 * <h2>使用示例</h2>
 * <pre>{@code
 * // 创建过滤处理器：只保留包含特定属性的数据点
 * Predicate<DataPoint> hasServiceName = dp -> dp.getAttributes().containsKey("service.name");
 * IProcessor filter = new FilterProcessorApp(hasServiceName);
 *
 * // 应用过滤
 * Flux<DataPoint> filtered = filter.process(dataStream);
 *
 * // 通过配置创建（默认接受所有数据点）
 * GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
 * IProcessor filter2 = new FilterProcessorApp(config);
 * }</pre>
 *
 * <h2>线程安全性</h2>
 * <p>该类是线程安全的。Predicate对象应该在构造时正确处理并发访问。</p>
 *
 * <h2>COLA架构定位</h2>
 * <p>位于App层，负责实现具体的处理逻辑，作为领域模型和外部接口之间的适配器。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 * @see IProcessor
 * @see Predicate
 * @see DataPoint
 */
public final class FilterProcessorApp implements IProcessor {
    
    private final Predicate<DataPoint> predicate;
    private final String attributeExpression;

    /**
     * 构造一个过滤处理器（通过配置）
     *
     * <p>使用配置创建过滤器，默认接受所有数据点。</p>
     *
     * @param config 处理器配置
     * @throws IllegalArgumentException 如果 config 为 null
     */
    public FilterProcessorApp(GatewayProperties.ProcessorConfig config) {
        if (config == null) {
            throw new IllegalArgumentException("config cannot be null");
        }
        
        this.attributeExpression = config.getConfig() != null && config.getConfig().containsKey("expression")
            ? config.getConfig().get("expression").toString()
            : "true";
        
        this.predicate = ExpressionParser.parse(attributeExpression);
    }

    /**
     * 表达式解析器，用于将字符串表达式转换为Predicate。
     *
     * <p>支持以下表达式语法：</p>
     * <ul>
     *   <li>简单相等：attributes['key'] == 'value'</li>
     *   <li>比较运算符：==, !=, &gt;, &lt;, &gt;=, &lt;=</li>
     *   <li>逻辑与：expr1 &amp;&amp; expr2</li>
     *   <li>逻辑或：expr1 || expr2</li>
     * </ul>
     */
    private static class ExpressionParser {
        private static final Pattern COMPARISON_PATTERN = Pattern.compile(
            "attributes\\['([^']+)']\\s*(==|!=|>=|<=|>|<)\\s*'([^']*)'"
        );

        /**
         * 解析表达式字符串为Predicate。
         *
         * @param expression 表达式字符串，支持比较运算和逻辑运算
         * @return 过滤断言
         */
        public static Predicate<DataPoint> parse(String expression) {
            if (expression == null || "true".equalsIgnoreCase(expression)) {
                return dp -> true;
            }

            String[] parts = expression.split("&&");
            if (parts.length > 1) {
                Predicate<DataPoint> combined = parse(parts[0].trim());
                for (int i = 1; i < parts.length; i++) {
                    combined = combined.and(parse(parts[i].trim()));
                }
                return combined;
            }

            parts = expression.split("\\|\\|");
            if (parts.length > 1) {
                Predicate<DataPoint> combined = parse(parts[0].trim());
                for (int i = 1; i < parts.length; i++) {
                    combined = combined.or(parse(parts[i].trim()));
                }
                return combined;
            }

            Matcher matcher = COMPARISON_PATTERN.matcher(expression);
            if (matcher.matches()) {
                String key = matcher.group(1);
                String operator = matcher.group(2);
                String value = matcher.group(3);
                return createComparisonPredicate(key, operator, value);
            }

            return dp -> {
                if (expression == null || "true".equalsIgnoreCase(expression)) {
                    return true;
                }

                Map<String, String> attributes = dp.getAttributes();
                if (attributes == null) {
                    return false;
                }

                for (Map.Entry<String, String> entry : attributes.entrySet()) {
                    String fullExpression = "attributes['" + entry.getKey() + "'] == '" + entry.getValue() + "'";
                    if (expression.equals(fullExpression)) {
                        return true;
                    }
                }
                return false;
            };
        }

        /**
         * 创建比较运算断言。
         *
         * @param key 属性键
         * @param operator 比较运算符（==, !=, >, <, >=, <=）
         * @param value 比较值
         * @return 比较断言
         */
        private static Predicate<DataPoint> createComparisonPredicate(
                String key, String operator, String value) {
            return dp -> {
                Map<String, String> attributes = dp.getAttributes();
                if (attributes == null || !attributes.containsKey(key)) {
                    return false;
                }

                String attrValue = attributes.get(key);
                int comparison = compareValues(attrValue, value);

                return switch (operator) {
                    case "==" -> comparison == 0;
                    case "!=" -> comparison != 0;
                    case ">"  -> comparison > 0;
                    case "<"  -> comparison < 0;
                    case ">=" -> comparison >= 0;
                    case "<=" -> comparison <= 0;
                    default -> throw new IllegalArgumentException("Unknown operator: " + operator);
                };
            };
        }

        /**
         * 比较两个值。
         *
         * <p>如果两个值都可以解析为数字，则按数值比较；否则按字符串比较。</p>
         *
         * @param v1 第一个值
         * @param v2 第二个值
         * @return 负数、0或正数，表示v1小于、等于或大于v2
         */
        private static int compareValues(String v1, String v2) {
            try {
                double n1 = Double.parseDouble(v1);
                double n2 = Double.parseDouble(v2);
                return Double.compare(n1, n2);
            } catch (NumberFormatException e) {
                return v1.compareTo(v2);
            }
        }
    }

    /**
     * 构造一个过滤处理器
     *
     * <p>使用指定的断言来过滤数据流。只有满足断言测试的数据点才会被传递。</p>
     *
     * @param predicate 用于测试每个数据点的断言，不能为 null
     * @throws IllegalArgumentException 如果 predicate 为 null
     */
    public FilterProcessorApp(Predicate<DataPoint> predicate) {
        try {
            this.predicate = Objects.requireNonNull(predicate, "Predicate cannot be null");
        } catch (NullPointerException e) {
            throw new IllegalArgumentException("Predicate cannot be null", e);
        }
        this.attributeExpression = "custom";
    }

    /**
     * 获取处理器配置
     *
     * @return 处理器配置
     */
    public GatewayProperties.ProcessorConfig getConfig() {
        GatewayProperties.ProcessorConfig config = new GatewayProperties.ProcessorConfig();
        config.setName("filter");
        config.setType("attribute-filter");
        config.setConfig(Map.of("expression", attributeExpression));
        return config;
    }

    Predicate<DataPoint> getPredicate() {
        return predicate;
    }

    /**
     * 处理输入数据流，过滤出满足条件的数据点
     *
     * <p>该方法对输入流中的每个数据点应用构造时提供的断言。
     * 只有断言返回true的数据点才会被传递到输出流。</p>
     *
     * <h3>处理特性</h3>
     * <ul>
     *   <li>非阻塞操作：使用Project Reactor的Flux.filter实现</li>
     *   <li>背压支持：遵循响应式流规范</li>
     *   <li>惰性求值：只有在订阅时才会开始过滤</li>
     * </ul>
     *
     * @param input 输入数据流，不能为 null
     * @return 过滤后的数据流，永远不会返回 null
     * @throws IllegalArgumentException 如果 input 为 null
     */
    @Override
    public Flux<DataPoint> process(Flux<DataPoint> input) {
        if (input == null) {
            throw new IllegalArgumentException("Input flux cannot be null");
        }
        return input.filter(predicate);
    }
}
