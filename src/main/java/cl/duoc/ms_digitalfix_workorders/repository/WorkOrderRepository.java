package cl.duoc.ms_digitalfix_workorders.repository;

import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;

import cl.duoc.ms_digitalfix_workorders.entity.WorkOrderEntity;

public interface WorkOrderRepository extends JpaRepository<WorkOrderEntity, String> {

    /** La orden con el ID mas alto. Compara texto: sirve porque el numero lleva ceros a la izquierda. */
    Optional<WorkOrderEntity> findTopByOrderByIdDesc();
}
