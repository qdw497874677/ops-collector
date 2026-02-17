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

public class AttributesProcessor<T> {

    public enum Action { INSERT, UPDATE, DELETE, HASH, UPSERT }

    private final List<AttributeAction> actions;
    private final Function<T, Map<String, String>> attributeExtractor;
    private final BiFunction<T, Map<String, String>, T> attributeSetter;

    private AttributesProcessor(Builder<T> builder) {
        this.actions = new ArrayList<>(builder.actions);
        this.attributeExtractor = builder.attributeExtractor;
        this.attributeSetter = builder.attributeSetter;
    }

    public Mono<T> process(T input) {
        if (input == null || actions.isEmpty()) {
            return Mono.justOrEmpty(input);
        }

        Map<String, String> attributes = new HashMap<>(attributeExtractor.apply(input));
        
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

    private String hashValue(String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) hexString.append('0');
                hexString.append(hex);
            }
            return hexString.toString().substring(0, 16);
        } catch (NoSuchAlgorithmException e) {
            return "hash-error";
        }
    }

    public static <T> Builder<T> builder() {
        return new Builder<>();
    }

    private static class AttributeAction {
        final Action action;
        final String key;
        final String value;

        AttributeAction(Action action, String key, String value) {
            this.action = action;
            this.key = key;
            this.value = value;
        }
    }

    public static class Builder<T> {
        private final List<AttributeAction> actions = new ArrayList<>();
        private Function<T, Map<String, String>> attributeExtractor = t -> Map.of();
        private BiFunction<T, Map<String, String>, T> attributeSetter = (t, m) -> t;

        public Builder<T> attributeExtractor(Function<T, Map<String, String>> extractor) {
            this.attributeExtractor = extractor;
            return this;
        }

        public Builder<T> attributeSetter(BiFunction<T, Map<String, String>, T> setter) {
            this.attributeSetter = setter;
            return this;
        }

        public Builder<T> insert(String key, String value) {
            actions.add(new AttributeAction(Action.INSERT, key, value));
            return this;
        }

        public Builder<T> update(String key, String value) {
            actions.add(new AttributeAction(Action.UPDATE, key, value));
            return this;
        }

        public Builder<T> delete(String key) {
            actions.add(new AttributeAction(Action.DELETE, key, null));
            return this;
        }

        public Builder<T> hash(String key) {
            actions.add(new AttributeAction(Action.HASH, key, null));
            return this;
        }

        public Builder<T> upsert(String key, String value) {
            actions.add(new AttributeAction(Action.UPSERT, key, value));
            return this;
        }

        public AttributesProcessor<T> build() {
            return new AttributesProcessor<>(this);
        }
    }
}
