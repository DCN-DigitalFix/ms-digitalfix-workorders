package cl.duoc.ms_digitalfix_workorders.service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.stereotype.Service;

import cl.duoc.ms_digitalfix_workorders.config.KafkaEventosProperties;
import cl.duoc.ms_digitalfix_workorders.entity.WorkOrderEntity;
import cl.duoc.ms_digitalfix_workorders.messaging.kafka.WorkOrderEvent;

/**
 * Publica en digitalfix.workorders.events. Es el productor que faltaba: sin
 * el, ms-digitalfix-audit y ms-digitalfix-report no reciben ningun evento
 * real, por mas que ya sepan consumir el topico.
 *
 * Mismo principio que WorkOrderEventPublisher (RabbitMQ): la mensajeria es
 * secundaria respecto del CRUD. La orden ya quedo guardada cuando se llama a
 * este publisher, asi que un Kafka caido no le quita al usuario su 201; el
 * fallo solo se registra en el log, nunca se relanza: los asincronos via
 * whenComplete y los sincronos de send() via try/catch.
 *
 * Los headers llevan la metadata (tipo, id, traza, origen) y el value los datos
 * de negocio; no contradice el noTypeInfo(): ese header llevaba el nombre de una
 * clase Java y acoplaba a los consumidores, estos son texto neutro.
 */
@Service
public class WorkOrderKafkaPublisher {

    private static final Logger log = LoggerFactory.getLogger(WorkOrderKafkaPublisher.class);

    @Autowired
    private KafkaTemplate<String, WorkOrderEvent> kafkaTemplate;

    @Autowired
    private KafkaEventosProperties props;

    public void publicarCreada(WorkOrderEntity orden) {
        publicar(WorkOrderEvent.ORDEN_CREADA, orden, null);
    }

    /** estadoAnterior debe capturarse ANTES de mutar la entidad: aqui ya no esta disponible. */
    public void publicarCambioEstado(WorkOrderEntity orden, String estadoAnterior) {
        publicar(WorkOrderEvent.ESTADO_CAMBIADO, orden, estadoAnterior);
    }

    private void publicar(String eventType, WorkOrderEntity orden, String estadoAnterior) {
        if (!props.habilitada()) {
            log.debug("Kafka desactivado, no se publica {} para la orden {}", eventType, orden.getId());
            return;
        }

        WorkOrderEvent evento = new WorkOrderEvent(
                UUID.randomUUID().toString(),
                eventType,
                Instant.now(),
                nuevoTraceId(),
                orden.getId(),
                estadoAnterior,
                orden.getEstado().name(),
                orden.getCliente(),
                orden.getTecnicoAsignado(),
                actorActual());

        // Clave = ordenId: todos los eventos de una orden caen en la misma
        // particion y audit/report los leen en el orden en que ocurrieron.
        // send() puede fallar de forma sincrona (metadatos del topico, id de
        // productor idempotente) antes de devolver el futuro; whenComplete no
        // lo ve. Se captura aqui para que un Kafka caido nunca rompa el HTTP.
        try {
            ProducerRecord<String, WorkOrderEvent> record =
                    new ProducerRecord<>(props.topics().workordersEvents(), orden.getId(), evento);
            agregarHeader(record, "eventType", eventType);
            agregarHeader(record, "eventId", evento.eventId());
            agregarHeader(record, "traceId", evento.traceId());
            agregarHeader(record, "source", "ms-digitalfix-workorders");
            agregarHeader(record, "contentType", "application/json");

            kafkaTemplate.send(record)
                    .whenComplete((resultado, error) -> {
                        if (error != null) {
                            log.error("No se pudo publicar {} para la orden {}: {}",
                                    eventType, orden.getId(), error.getMessage());
                        } else {
                            log.info("Publicado {} para la orden {} en la particion {}",
                                    eventType, orden.getId(), resultado.getRecordMetadata().partition());
                        }
                    });
        } catch (RuntimeException e) {
            log.error("No se pudo publicar {} para la orden {}: {}",
                    eventType, orden.getId(), e.getMessage());
        }
    }

    private void agregarHeader(ProducerRecord<String, WorkOrderEvent> record, String nombre, String valor) {
        record.headers().add(nombre, valor.getBytes(StandardCharsets.UTF_8));
    }

    /** El actor viaja en el evento para que audit lo conserve; "sistema" cubre llamadas sin JWT (seed, tests). */
    private String actorActual() {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth instanceof JwtAuthenticationToken jwtAuth) {
            return jwtAuth.getToken().getSubject();
        }
        return "sistema";
    }

    private String nuevoTraceId() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
