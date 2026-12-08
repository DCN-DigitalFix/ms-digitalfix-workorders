package cl.duoc.ms_digitalfix_workorders.service;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import cl.duoc.ms_digitalfix_workorders.config.KafkaEventosProperties;
import cl.duoc.ms_digitalfix_workorders.dto.EstadoOT;
import cl.duoc.ms_digitalfix_workorders.entity.WorkOrderEntity;
import cl.duoc.ms_digitalfix_workorders.messaging.kafka.WorkOrderEvent;

@ExtendWith(MockitoExtension.class)
class WorkOrderKafkaPublisherTest {

    @Mock
    private KafkaTemplate<String, WorkOrderEvent> kafkaTemplate;

    @Captor
    private ArgumentCaptor<ProducerRecord<String, WorkOrderEvent>> captor;

    private final KafkaEventosProperties props =
            new KafkaEventosProperties(true, new KafkaEventosProperties.Topics("digitalfix.workorders.events"));

    private final WorkOrderEntity orden = new WorkOrderEntity(
            "OT-0001", "Cliente Prueba", "Descripcion", "Direccion",
            EstadoOT.INGRESADA, null, "sistema", LocalDateTime.now(), LocalDateTime.now());

    @Test
    void publicaConLaOrdenIdComoClaveYElTopicoConfigurado() {
        // El futuro se arma ANTES del when(...): crear el mock de SendResult
        // dentro del argumento de thenReturn() deja la stubbing "a medias"
        // para Mockito (UnfinishedStubbingException), porque mock(...) y
        // when(...) de otro mock se ejecutan mientras la primera stubbing
        // todavia esta en curso.
        CompletableFuture<SendResult<String, WorkOrderEvent>> futuro = futuroExitoso();
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(futuro);

        WorkOrderKafkaPublisher publisher = crearPublisher(props);
        publisher.publicarCreada(orden);

        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, WorkOrderEvent> record = captor.getValue();
        org.assertj.core.api.Assertions.assertThat(record.topic()).isEqualTo("digitalfix.workorders.events");
        org.assertj.core.api.Assertions.assertThat(record.key()).isEqualTo("OT-0001");

        WorkOrderEvent evento = record.value();
        org.assertj.core.api.Assertions.assertThat(evento.eventType()).isEqualTo(WorkOrderEvent.ORDEN_CREADA);
        org.assertj.core.api.Assertions.assertThat(evento.ordenId()).isEqualTo("OT-0001");
        org.assertj.core.api.Assertions.assertThat(evento.estadoAnterior()).isNull();
        org.assertj.core.api.Assertions.assertThat(evento.estadoNuevo()).isEqualTo("INGRESADA");

        org.assertj.core.api.Assertions.assertThat(record.headers()).extracting(Header::key)
                .containsExactlyInAnyOrder("eventType", "eventId", "traceId", "source", "contentType");
        org.assertj.core.api.Assertions.assertThat(header(record, "eventType")).isEqualTo(WorkOrderEvent.ORDEN_CREADA);
        org.assertj.core.api.Assertions.assertThat(header(record, "eventId")).isEqualTo(evento.eventId());
        org.assertj.core.api.Assertions.assertThat(header(record, "traceId")).isEqualTo(evento.traceId());
        org.assertj.core.api.Assertions.assertThat(header(record, "source")).isEqualTo("ms-digitalfix-workorders");
        org.assertj.core.api.Assertions.assertThat(header(record, "contentType")).isEqualTo("application/json");
    }

    @Test
    void unCambioDeEstadoIncluyeElEstadoAnterior() {
        CompletableFuture<SendResult<String, WorkOrderEvent>> futuro = futuroExitoso();
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(futuro);

        orden.setEstado(EstadoOT.ASIGNADA);
        WorkOrderKafkaPublisher publisher = crearPublisher(props);
        publisher.publicarCambioEstado(orden, "INGRESADA");

        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, WorkOrderEvent> record = captor.getValue();
        org.assertj.core.api.Assertions.assertThat(record.topic()).isEqualTo("digitalfix.workorders.events");
        org.assertj.core.api.Assertions.assertThat(record.key()).isEqualTo("OT-0001");
        org.assertj.core.api.Assertions.assertThat(header(record, "eventType")).isEqualTo(WorkOrderEvent.ESTADO_CAMBIADO);

        WorkOrderEvent evento = record.value();
        org.assertj.core.api.Assertions.assertThat(evento.eventType()).isEqualTo(WorkOrderEvent.ESTADO_CAMBIADO);
        org.assertj.core.api.Assertions.assertThat(evento.estadoAnterior()).isEqualTo("INGRESADA");
        org.assertj.core.api.Assertions.assertThat(evento.estadoNuevo()).isEqualTo("ASIGNADA");
    }

    @Test
    void unFalloDelBrokerNoPropagaExcepcionHaciaElFlujoDeNegocio() {
        CompletableFuture<SendResult<String, WorkOrderEvent>> futuroFallido = new CompletableFuture<>();
        futuroFallido.completeExceptionally(new RuntimeException("el cluster no respondio"));

        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(futuroFallido);

        WorkOrderKafkaPublisher publisher = crearPublisher(props);

        assertThatCode(() -> publisher.publicarCreada(orden)).doesNotThrowAnyException();
    }

    @Test
    void conKafkaDeshabilitadoNoLlamaAlTemplate() {
        KafkaEventosProperties desactivado =
                new KafkaEventosProperties(false, new KafkaEventosProperties.Topics("digitalfix.workorders.events"));
        WorkOrderKafkaPublisher publisher = crearPublisher(desactivado);

        publisher.publicarCreada(orden);

        verifyNoInteractions(kafkaTemplate);
    }

    private String header(ProducerRecord<String, WorkOrderEvent> record, String nombre) {
        return new String(record.headers().lastHeader(nombre).value(), StandardCharsets.UTF_8);
    }

    /** WorkOrderKafkaPublisher se inyecta por campo: no tiene constructor que invocar. */
    private WorkOrderKafkaPublisher crearPublisher(KafkaEventosProperties props) {
        WorkOrderKafkaPublisher publisher = new WorkOrderKafkaPublisher();
        ReflectionTestUtils.setField(publisher, "kafkaTemplate", kafkaTemplate);
        ReflectionTestUtils.setField(publisher, "props", props);
        return publisher;
    }

    private CompletableFuture<SendResult<String, WorkOrderEvent>> futuroExitoso() {
        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("digitalfix.workorders.events", 0), 0, 0, 0, 0, 0);
        SendResult<String, WorkOrderEvent> resultado = mock(SendResult.class);
        when(resultado.getRecordMetadata()).thenReturn(metadata);
        return CompletableFuture.completedFuture(resultado);
    }
}
