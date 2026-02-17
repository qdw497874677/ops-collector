package com.otel.gateway.domain.processor;

import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * 属性处理器.
 * 对数据的属性执行 INSERT/UPDATE/DELETE/HASH/UPSERT 操作.
 *
 * @param <T> 处理的数据类型
 */
public final class AttributesProcessor<T> {

    /** 十六进制掩码. */
    private static final int HEX_MASK = 0xff;

    /** 哈希截断长度. */
    private static final int HASH_LENGTH = 16;

    /** 属性动作列表. */
    private final List<AttributeAction> actions;

    /** 属性提取器. */
    private final Function<T, Map<String, String>> attributeExtractor;

    /** 属性设置器. */
    private final BiFunction<T, Map<String, String>, T> attributeSetter;

    /**
     * 构造属性处理器.
     * @param builder 构建器
     */
    private AttributesProcessor(final Builder<T> builder) {
        this.actions = new ArrayList<>(builder.actions);
        this.attributeExtractor = builder.attributeExtractor;
        this.attributeSetter = builder.attributeSetter;
    }

    /**
     * 处理数据.
     * @param input 输入数据
     * @return 处理结果
     */
    public Mono<T> process(final T input) {
        if (input == null || actions.isEmpty()) {
            return Mono.justOrEmpty(input);
        }

        Map<String, String> attributes =
                new HashMap<>(attributeExtractor.apply(input));

        for (AttributeAction action : actions) {
            switch (action.action) {
                case INSERT:
                    if (!attributes.containsKey(action.key)) {
                        attributes.put(action.key, action.value);
                    }
                    break;
                case UPDATE:
                    if (attributes.containsKey(action.key)) {
                        attributes.put(action.key, action.value);
                    }
                    break;
                case DELETE:
                    attributes.remove(action.key);
                    break;
                case HASH:
                    if (attributes.containsKey(action.key)) {
                        String val = attributes.get(action.key);
                        if (val != null) {
                            attributes.put(action.key, hashValue(val));
                        }
                    }
                    break;
                case UPSERT:
                    attributes.put(action.key, action.value);
                    break;
                default:
                    break;
            }
        }

        return Mono.just(attributeSetter.apply(input, attributes));
    }

    /**
     * 哈希值.
     * @param value 原始值
     * @return 哈希值
     */
    private String hashValue(final String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(HEX_MASK & b);
                if (hex.length() == 1) {
                    hexString.append('0');
                }
                hexString.append(hex);
            }
            return hexString.toString().substring(0, HASH_LENGTH);
        } catch (NoSuchAlgorithmException e) {
            return "hash-error";
        }
    }

    /**
     * 创建构建器.
     * @param <T> 数据类型
     * @return 构建器
     */
    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    /**
     * 属性动作.
     */
    private static final class AttributeAction {

        /** 动作类型. */
        private final Action action;

        /** 键. */
        private final String key;

        /** 值. */
        private final String value;

        /**
         * 构造属性动作.
         * @param act 动作类型
         * @param k 键
         * @param v 值
         */
        AttributeAction(final Action act, final String k, final String v) {
            this.action = act;
            this.key = k;
            this.value = v;
        }
    }

    /**
     * 动作枚举.
     */
    public enum Action {
        /** 插入（不存在时）. */
        INSERT,
        /** 更新（存在时）. */
        UPDATE,
        /** 删除. */
        DELETE,
        /** 哈希. */
        HASH,
        /** 插入或更新. */
        UPSERT
    }

    /**
     * 构建器.
     *
     * @param <T> 数据类型
     */
    public static final class Builder<T> {

        /** 属性动作列表. */
        private final List<AttributeAction> actions = new ArrayList<>();

        /** 属性提取器. */
        private Function<T, Map<String, String>> attributeExtractor =
                t -> Map.of();

        /** 属性设置器. */
        private BiFunction<T, Map<String, String>, T> attributeSetter =
                (t, m) -> t;

        /**
         * 设置属性提取器.
         * @param extractor 提取器
         * @return this
         */
        public Builder<T> attributeExtractor(
                final Function<T, Map<String, String>> extractor) {
            this.attributeExtractor = extractor;
            return this;
        }

        /**
         * 设置属性设置器.
         * @param setter 设置器
         * @return this
         */
        public Builder<T> attributeSetter(
                final BiFunction<T, Map<String, String>, T> setter) {
            this.attributeSetter = setter;
            return this;
        }

        /**
         * 添加插入动作.
         * @param key 键
         * @param value 值
         * @return this
         */
        public Builder<T> insert(final String key, final String value) {
            actions.add(new AttributeAction(Action.INSERT, key, value));
            return this;
        }

        /**
         * 添加更新动作.
         * @param key 键
         * @param value 值
         * @return this
         */
        public Builder<T> update(final String key, final String value) {
            actions.add(new AttributeAction(Action.UPDATE, key, value));
            return this;
        }

        /**
         * 添加删除动作.
         * @param key 键
         * @return this
         */
        public Builder<T> delete(final String key) {
            actions.add(new AttributeAction(Action.DELETE, key, null));
            return this;
        }

        /**
         * 添加哈希动作.
         * @param key 键
         * @return this
         */
        public Builder<T> hash(final String key) {
            actions.add(new AttributeAction(Action.HASH, key, null));
            return this;
        }

        /**
         * 添加插入或更新动作.
         * @param key 键
         * @param value 值
         * @return this
         */
        public Builder<T> upsert(final String key, final String value) {
            actions.add(new AttributeAction(Action.UPSERT, key, value));
            return this;
        }

        /**
         * 构建处理器.
         * @return 属性处理器
         */
        public AttributesProcessor<T> build() {
            return new AttributesProcessor<>(this);
        }
    }
}
