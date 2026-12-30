package com.xddcodec.fs.file.pipeline.outbox;

import org.apache.ibatis.annotations.Mapper;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.context.annotation.Configuration;

/**
 * 显式注册 M4 管线新增的 Outbox、消费幂等与收集箱查重 Mapper 包（仅扫描标注 @Mapper 的接口）。
 */
@Configuration
@MapperScan(
        basePackages = {
                "com.xddcodec.fs.file.pipeline.outbox",
                "com.xddcodec.fs.file.pipeline.dedup"
        },
        annotationClass = Mapper.class
)
public class DocVaultPipelineMapperConfiguration {
}
