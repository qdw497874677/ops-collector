package com.otel.gateway.domain.connector;

import com.otel.gateway.domain.model.SignalType;

/**
 * Connector 接口 - 跨信号数据转换器
 * COLA: Domain 层接口，不依赖框架
 * @param <IN> 输入信号类型
 * @param <OUT> 输出信号类型
 */
public interface IConnector<IN, OUT> {

    /**
     * 获取输入信号类型
     */
    SignalType inputType();

    /**
     * 获取输出信号类型
     */
    SignalType outputType();

    /**
     * 执行信号转换
     * @param input 输入数据
     * @return 转换后的输出数据
     */
    OUT connect(IN input);

    /**
     * 获取 Connector 名称
     */
    default String getName() {
        return this.getClass().getSimpleName();
    }

    /**
     * 获取 Connector 描述
     */
    default String getDescription() {
        return inputType().getName() + " → " + outputType().getName();
    }
}
