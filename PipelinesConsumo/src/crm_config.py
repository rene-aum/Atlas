"""
Configuration for the Salesforce CRM ingestion into Atlas Consumo.

The dictionaries live here so field changes from Salesforce can be reviewed in
one place, instead of being hidden inside notebook cells.
"""

ID_AM_DUMMIES = [1067687,
                 1067696,
                 1067711,
                 1067720,
                 1067648,
                 1067654,
                 1067669,
                 1067678
                 ]

CRM_SOURCE_FOLDER_ID = "17jg82rYHkuGf2Vbx_HIvEWNjQuRZvulv"

# Set this from the notebook or constants once the traceability folder exists.
CRM_RAW_SNAPSHOT_FOLDER_ID = "1m5LMB1ushE6VzhbuRNBJV9OE6TSDbcBm"

# Optional folder for the "latest" raw CRM snapshot. Files here keep stable
# names like RawCrmPedidos.csv and are overwritten/upserted on each run.
CRM_RAW_LATEST_FOLDER_ID = "1GIjtJ52Epb_aYXGoCE-QFXTnEreptQiE"

# Optional folder for timestamped TXT execution logs. If None, the pipeline
# functions can receive log_folder_id explicitly from the notebook.
CRM_LOG_FOLDER_ID = "1N3cUWCQ1B8CmaY8loaaGl81NOWjpboTD"
CSV_ENCODING = 'utf-8'
CRM_SHEET_NAME = "Sheet1"

# IDs for TABLAS COMSUMO PROD & TABLAS CONSUMO DEV folders
PROD_TABLAS_CONSUMO = "1PKqz6QeHCc9ythcU7LsSnu-6l_5rdGtV"
DEV_TABLAS_CONSUMO = "16vIOvMh94fWOYb24mFIt1XADdCZK6N7b"

# Existing Atlas Consumo tables that enrich CRM reports. They are not temporary
# Salesforce exports, so they are read as external dependencies rather than
# copied into the CRM raw-snapshot folder.
CRM_EXTERNAL_SHEET_INPUTS = {
    "AcClientes": {
        "spreadsheet_id": "1Re7omesAjvf8hoQ9n_BTCMBUnM37YOj6VOJTZHs3I6I",
        "required_columns": ["id_am", "nickname", "phone", "email"],
    },
}

CRM_SOURCE_FILES = {
    "pedidos": {
        "source_file": "pedidos.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmPedidos",
    },
    "oportunidades": {
        "source_file": "oportunidades.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmOportunidades",
    },
    "casos": {
        "source_file": "casos.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmCasos",
    },
    "citas": {
        "source_file": "citas.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmCitas",
    },
    "solicitudes_credito": {
        "source_file": "solicitudes.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmSolicitudesCredito",
    },
    "historico_casos": {
        "source_file": "historico_casos.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmHistoricoCasos",
    },
    "historico_citas": {
        "source_file": "historico_citas.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmHistoricoCitas",
    },
    "historico_oportunidades": {
       "source_file": "historico_oportunidades.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmHistoricoOportunidades", 
    },
    "catalogo_usuarios": {
        "source_file": "catalogo_usuarios.csv",
        "sheet_name": CRM_SHEET_NAME,
        "raw_snapshot_name": "RawCrmCatalogoAsesores",
    }
}

CRM_RENAME_DICTS = {
    "pedidos": {
        "OrderNumber": "sf_order_id",
        "MX_ATN_CommerceId__c": "commerce_order_id",
        "AccountId": "account_id_sf",
        "Account.Name": "nombre_vendedor",
        "Account.MX_ATN_CommerceId__c": "id_am_vendedor",
        "Account.MX_ATN_Status__c": "status_vendedor",
        "MX_ATN_BuyerId__r.Name": "nombre_comprador",
        "MX_ATN_BuyerId__r.MX_ATN_CommerceId__c": "id_am_comprador",
        "Status": "status",
        "TotalAmount": "total_amount",
        "CreatedDate": "created_date",
        "MX_ATN_Anticipo__c": "anticipo",
        "MX_ATN_AssetId__r.Product2.Name": "descripcion_auto",
        "MX_ATN_AssetId__r.MX_ATN_VehiclesId__r.MX_ATN_ChassisNumber__c": "vin",
        "OpportunityId": "opportunity_id",
        "Opportunity.Name": "opportunity_name",
        "MX_ATN_AssetId__r.MX_ATN_CommerceId__c":"sku"
    },
    "oportunidades": {
        "Id": "opportunity_id",
        "Name": "opportunity_name",
        "CreatedDate": "opportunity_created_date",
        "MX_ATN_Fecha_Asignacion__c": "fecha_asignacion",
        "Owner.Name": "opportunity_owner",
        "OwnerId": "owner_id",
        "Account.Name": "nombre_comprador",
        "Account.MX_ATN_CommerceId__c": "id_am_comprador",
        "LastModifiedDate": "last_modified_date",
        "LeadSource": "opportunity_source",
        "MX_ATN_Puntaje_Buro__c": "perf_bc_score",
        "MX_ATN_Intencion_Pago__c": "perf_intencion_pago",
        "MX_ATN_Contactado__c": "perf_contactado",
        "MX_ATN_Cliente_Interesado__c": "perf_interesado",
        "MX_ATN_Comentarios_Perfilamiento__c": "perf_comentarios",
        "MX_ATN_Canal_Respuesta_Contacto__c": "perf_canal_respuesta",
        "MX_ATN_Fecha_Primer_Contacto__c": "perf_fecha_primer_contacto",
        "MX_ATN_Fecha_Ultimo_Contacto__c": "perf_fecha_ultimo_contacto",
        "MX_ATN_Contacto_Otro_Momento__c": "perf_contacto_otro_momento",
        "MX_ATN_Fecha_Siguiente_Contacto__c": "perf_fecha_sig_contacto",
        "MX_ATN_Contactado_Credito__c": "cred_contactado",
        "MX_ATN_Perfilamiento_Credito__c": "cred_perfilamiento_credit",
        "MX_ATN_Canal_Respuesta_Credito__c": "cred_canal_respuesta_credito",
        "StageName":"opportunity_stage",
        "MX_ATN_Motivo_cierre__c":"motivo_cierre_oportunidad",
        "MX_ATN_Detalle_Cierre__c":"detalle_motivo_cierre_oportunidad"
    },
    "casos": {
        "Id": "case_id",
        "Subject": "case_subject",
        "Owner.Name": "case_owner_name_perf_sc",
        "OwnerId": "case_owner_id_perf_sc",
        "CaseNumber": "case_number",
        "CreatedDate": "case_created_date",
        "ClosedDate": "case_closed_date",
        "MX_ATN_Order__c": "order_c",
        "MX_ATN_Order__r.OrderNumber": "sf_order_id",
        "MX_ATN_Order__r.MX_ATN_CommerceId__c": "commerce_order_id",
        "MX_ATN_Oportunidad__c": "opportunity_id",
        "Status": "case_status",
        "MX_ATN_Oportunidad__r.Name": "opportunity_name",
    },
    "citas": {
        "CreatedDate": "created_date",
        "AppointmentNumber": "numero_cita",
        "MX_ATN_OrderId__r.MX_ATN_CommerceId__c": "commerce_order_id",
        "MX_ATN_OrderId__r.OpportunityId": "opportunity_id",
        "MX_ATN_vehicle__c": "marca",
        "Account.MX_ATN_CommerceId__c": "id_am",
        "SchedStartTime": "sched_start_time",
        "SchedEndTime": "sched_end_time",
        "MX_ATN_WorkTypeName__c": "work_type_name",
        "Status": "status",
        "MX_ATN_OrderId__r.Opportunity.Name": "opportunity_name",
        "ServiceTerritory.Name": "territorio_cita",
        "MX_ATN_Fecha_Checkin__c":"fecha_checkin",
        "MX_ATN_Fecha_Checkout__c":"fecha_checkout",
        "MX_ATN_RescheduleDate__c":"fecha_reagendamiento",
        "CancellationReason": "motivo_cancelacion"
    },
    "solicitudes_credito": {
        "MX_ATN_Oportunidad__c": "opportunity_id",
        "MX_ATN_Oportunidad__r.Name": "opportunity_name",
        "MX_ATN_Tipo_Credito__c": "tipo_credito",
        "MX_ATN_Proveedor__c": "proveedor_credito",
        "MX_ATN_creditId__c": "folio",
        "MX_ATN_Tipo_Conclusion_Flujo_Credito__c": "tipo_conclusion_flujo_credito",
        "Name": "simulation_name",
        "MX_ATN_Status__c": "status_solicitud",
        "MX_ATN_Account__c": "id_cuenta",
        "MX_ATN_Account__r.Name": "nombre_cliente",
        "MX_ATN_Account__r.MX_ATN_CommerceId__c": "id_am_comprador",
        # "MX_ATN_Tipo_Solicitud__c": "tipo_solicitud", 
        "OwnerId": "owner_id",
        "Owner.Name": "owner_name",
        "CreatedDate": "created_date",
        "MX_ATN_Id_Simulacion__c": "simulation_id",
        "MX_ATN_No_Mensualidades__c": "mensualidades",
        "MX_ATN_Folio_Cotizacion__c": "folio_cotizacion",
        "MX_ATN_Mensualidad__c": "mensualidad",
        "MX_ATN_interestedRate__c": "tasa_interes",
        "MX_ATN_CreditoAprobado__c": "credito_aprobado",
        "MX_ATN_Engache__c": "enganche",
        "MX_ATN_SeguroDanos__c": "seguro_danos",
        "MX_ATN_SeguroVida__c": "seguro_vida",
        "MX_ATN_NombreConta__c": "nombre_conta",
        "MX_ATN_Comision_de_Apertura__c": "comision_apertura",
        "MX_ATN_Fecha_Oferta__c": "fecha_oferta",
        "MX_ATN_damageInsuranceTypePayment__c": "tipo_pago_seguro_danos",
        "MX_ATN_Metodo_Pago_Seguro_Vida__c": "tipo_pago_seguro_vida",
        "MX_ATN_Ingreso_Solicitud_BBVA__c": "ingreso_solicitud",
        "MX_ATN_Fecha_Ingreso_BBVA__c": "fecha_ingreso_solicitud",
        "MX_ATN_Fecha_Vigencia__c": "fecha_vigencia",
        "MX_ATN_Fecha_Dictamen_BBVA__c": "fecha_dictamen",
        "MX_ATN_Fecha_Cierre_Credito__c": "fecha_cierre_credito",
        "MX_ATN_Tipo_Inicio_Flujo_Credito__c": "tipo_inicio_flujo_credito",
        "MX_ATN_Motivo_Cierre_Credito__c": "motivo_cierre_credito",
        "MX_ATN_Activo__c": "activo_c",
        "MX_ATN_Reactivacion_Credito__c": "reactivacion_credito",
        "MX_ATN_Comentario__c": "comentario",
        "MX_ATN_Documentacion__c": "documentacion",
        "MX_ATN_Ajustado__c": "ajustado",
        "MX_ATN_Pedido__r.MX_ATN_CommerceId__c": "commerce_order_id",
        "MX_ATN_Activo__r.MX_ATN_CommerceId__c": "sku",
    },
    "historico_casos": {
        "Id": "id_log",
        "IsDeleted": "is_deleted",
        "CaseId": "case_id",
        "CreatedById": "created_by_id",
        "CreatedDate": "created_date",
        "Field": "field",
        "DataType": "data_type",
        "OldValue": "old_value",
        "NewValue": "new_value",
        "CreatedBy.Name": "created_by",
    },
    "historico_citas": {
            "Id": "id_log",
            "IsDeleted": "is_deleted",
            "ServiceAppointmentId": "cita_id",
            "CreatedById": "created_by_id",
            "CreatedDate": "created_date",
            "Field": "field",
            "DataType": "data_type",
            "OldValue": "old_value",
            "NewValue": "new_value",
            "CreatedBy.Name": "created_by",
            "ServiceAppointment.AppointmentNumber":"numero_cita"
        },

    "historico_oportunidades": {
                "Id": "id_log",
                "IsDeleted": "is_deleted",
                "OpportunityId": "opportunity_id",
                "CreatedById": "created_by_id",
                "CreatedDate": "created_date",
                "Field": "field",
                "DataType": "data_type",
                "OldValue": "old_value",
                "NewValue": "new_value",
                "CreatedBy.Name": "created_by",
            },
    "catalogo_usuarios": {"Id":"id",
               "Name":"name",
               "Email":"email",
               "Department":"equipo",
               "Division":"division"
               }
}

CRM_REQUIRED_COLUMNS = {
    table_name: list(rename_dict.keys())
    for table_name, rename_dict in CRM_RENAME_DICTS.items()
}

DICT_IDS_REPORTES_PIPELINE = {
    'AcClientes':'Silver/Atlas/ProcClientes/',
    'AcPublicaciones':'Silver/Atlas/ProcPublicaciones/',
    'AcPedidos':'Silver/Atlas/ProcPedidos/',
    'AcAdobeFunnelCompradorTotal':'Silver/Atlas/ProcComprador_Total/',
    'AcAdobeFunnelCompradorUsuario':'Silver/Atlas/ProcComprador_Usuario/',
    'AcAdobeFunnelVendedorTotal':'Silver/Atlas/ProcVendedor_Total/',
    'AcAdobeFunnelVendedorUsuario':'Silver/Atlas/ProcVendedor_Usuario/',
    'AcVisitasUnicas':'Silver/Atlas/ProcVisitasUnicas/',
    'AcProductViews':'Silver/Atlas/ProcPDPViews/',
    'AcSkuExtra':'Silver/Atlas/ProcVehiculosExtra/',
    'AcPublicacionesCanceladas':'Gold/Commerce/vsCancellationLog/',
    'AcWishlist':'Silver/Commerce/reporteWishlist/',
    'AcNotasOportunidad' : 'Silver/Atlas/ProcNotas/'
}

###### REGLAS DE NEGOCIO PARA FILTRAR DATOS DE CRM ######

CRM_WORK_TYPES_COMPRADOR = [
    "cita inicial visita comprador",
    "cita final busca vehiculo",
]

CRM_WORK_TYPES_VENDEDOR = [
    "cita recogida vehiculo",
    "cita final entrega vehiculo",
    "revision mecanica inicial",
    "revision mecanica final",
    "cita inicial entrega vehiculo",
    "recogida vehiculo",
]

CRM_STATUS_CITA_COMPLETA = ["completa"]

CRM_STATUS_PEDIDOS_ABIERTOS = [
    "revision de auto",
    "auto en cita",
    "negociacion de precio",
    "acuerdo de compraventa",
    "formalizacion de compra",
    "cita para entrega",
]

# Business parameters used by the Sales Center profiling KPI layer.
# Values are normalized to lowercase and without accents before comparison.
CRM_EQUIPOS_ESPACIOS = [
    "patriotismo",
    "satelite",
    "torre_bbva",
    "gran sur",
    "torre bbva"
]

CRM_EQUIPOS_SALES_CENTER = [
    "cdmx",
    "mid",
    "celula credito",
]

CRM_EQUIPOS_OPERATIVOS = {
    **dict.fromkeys(CRM_EQUIPOS_ESPACIOS, 'espacios fisicos'),
    **dict.fromkeys(CRM_EQUIPOS_SALES_CENTER, 'sales center'),
    'integration user': 'integration user',
}

CRM_CRITERIOS_AGENDAMIENTO_CITAS = {
    'rol': ['desconocido', 'comprador'],
    'wtn': ['desconocido', 'cita inicial visita comprador']
}

CRM_CRITERIOS_SHOW_CITAS = [
    'completa',
    'en progreso'
    ]
# estos de momento no se están usando pero son una versión alternativa de sacar los shows
CRM_CRITERIOS_HISTSHOW_CITAS = [
    'completed',
    'in progress'
    ]
CRM_CRITERIOS_CITA_CANCELADA = [
    'canceled',
    'canceledbuyer',
    'canceledseller',
    'noshowbuyer',
    'noshowseller',
    'no show - buyer'
]

############### CONFIGURACION DE OUTPUTS ########################

CRM_CONSUMO_OUTPUT_IDS = {
    # Current draft outputs from ConstruccionReportesCrm.ipynb.
    # Replace these IDs when the final Atlas Consumo files are created.
    "reporte_oportunidades":           "108tBedxAlNDLdhmE-sctxkZK37woxLxWuY7blMbNzpM",
    "reporte_simulaciones":            "1bS-WZOVBBVR77jLbH5kZTIdlAMWGpcHyxA35zP-8skw",
    "reporte_historico_oportunidades": "1VXM04_8_t44oybLa0KHvScQidSo-m2wNWYMX48tvrHU",
    "reporte_citas":                   "1IPCZpxirJUzVx7rzn54wjCXl6UlOvdySlva8un4Tloc",
    "reporte_ventas":                  "1LQ2RM5mQPhxwhxwoaPUO7J62jomNBmrsdNk3jzO8t48",
}

CRM_CONSUMO_SHEET_NAMES = {
    "reporte_oportunidades":           "Hoja 1",
    "reporte_simulaciones":            "Hoja 1",
    "reporte_historico_oportunidades": "Hoja 1",
    "reporte_citas":                   "Hoja 1",
    "reporte_ventas":                  "Hoja 1",
}

# Silver DL sources for each CRM raw table.
# Values are relative to 'aws-s3-reporte-atenea-usorg-nprd/data/' — same
# convention as DICT_IDS_REPORTES_PIPELINE so both loops share the same prefix.
DICT_IDS_CRM_DL = {
    "historico_oportunidades": "Silver/Atlas/ProcHistoricoOportunidades/",
    "citas":                   "Silver/Atlas/ProcCitas/",
    "oportunidades":           "Silver/Atlas/ProcOportunidades/",
    "historico_citas":         "Silver/Atlas/ProcHistoricoCitas/",
    "historico_casos":         "Silver/Atlas/ProcCasosCrmHistorico/",
    "casos":                   "Silver/Atlas/ProcCasosCrm/",
    "pedidos":                 "Silver/Atlas/ProcPedidos/",
    "solicitudes_credito":     "Silver/Atlas/ProcSolicitudesCredito/",
    "catalogo_usuarios_tec":   "Silver/Atlas/ProcCatalogoUsuarios/",
}

CRM_REPORTE_SIMULACIONES_COLUMNS= ['opportunity_id',
    'opportunity_name',
    'flag_eda',
    'tipo_credito',
    'proveedor_credito',
    'folio',
    'tipo_conclusion_flujo_credito',
    'simulation_name',
    'status_solicitud',
    'asesor',
    'id_am_comprador',
    'created_date',
    'simulation_id',
    'mensualidades',
    'folio_cotizacion',
    'mensualidad',
    'tasa_interes',
    'credito_aprobado',
    'enganche',
    'seguro_danos',
    'seguro_vida',
    'comision_apertura',
    'fecha_oferta',
    'tipo_pago_seguro_danos',
    'tipo_pago_seguro_vida',
    'ingreso_solicitud',
    'fecha_ingreso_solicitud',
    'fecha_vigencia',
    'fecha_dictamen',
    'fecha_cierre_credito',
    'tipo_inicio_flujo_credito',
    'motivo_cierre_credito',
    'reactivacion_credito',
    'comentario',
    'documentacion',
    'ajustado',
    
    ]

CRM_REPORTE_OPORTUNIDADES_COLUMNS = [
    "opportunity_id",
    "opportunity_name",
    "opportunity_created_date",
    "opportunity_created_date_day",
    "fecha_asignacion",
    "opportunity_owner",
    "owner_id",
    "opportunity_owner_equipo",
    "nombre_comprador",
    "id_am_comprador",
    "last_modified_date",
    "opportunity_source",
    "opportunity_source_aux",
    "opportunity_stage",
    "flag_caso_tomado_perf_sc",
    "asesor_caso_tomado_perf_sc",
    "equipo_asesor_caso_tomado_perf_sc",
    "fecha_asignacion_perfilamiento_sc",
    "fecha_caso_tomado_sc",
    "case_owner_name_perf_sc",
    "case_owner_id_perf_sc",
    "case_owner_equipo_perf_sc",
    "case_id_perfilamiento_sc",
    "case_status_perfilamiento_sc",
    
    "perf_bc_score",
    "perf_intencion_pago",
    "perf_contactado",
    "perf_interesado",
    "perf_comentarios",
    "perf_canal_respuesta",
    "perf_fecha_primer_contacto",
    "perf_fecha_ultimo_contacto",
    "perf_contacto_otro_momento",
    "perf_fecha_sig_contacto",

    # "flag_perfilamento_credito",
    # "asesor_perfilamiento_credito",
    # "asesor_perfilamiento_credito_id",
    # "equipo_asesor_perfilamiento_credito",
    # "fecha_asignacion_perfilamiento_credito",
    # "case_id_perfilamiento_credito",
    # "case_status_perfilamiento_credito",
    # "cred_contactado",
    # "cred_perfilamiento_credit",
    # "cred_canal_respuesta_credito",

    "numero_pedidos",
    "numero_pedidos_abiertos",
    "fecha_primer_pedido",
    "fecha_ultimo_pedido",
    "n_simulaciones_credito",
    "n_simulaciones_con_folio",
    "n_simulaciones_preaceptadas", 
    "n_simulaciones_contingencia",
    "simulation_name_op",
    "created_date_sim_op",
    "tipo_credito",
    "flag_cita_agendada_oportunidad",
    "flag_cita_sin_pedido_agendada",
    "flag_cita_sin_pedido_show",
    "fecha_primera_cita_visita_comp",
    "fecha_ultima_cita_visita_comp",
    "flag_cita_show_oportunidad",
    "stage_antes_de_cierre",
    "usuario_que_cerro",
    "equipo_que_cerro",
    "fecha_cierre",
    "motivo_cierre_oportunidad",
    "detalle_motivo_cierre_oportunidad",
    "primer_booker_comprador",
    "equipo_primer_booker_comprador"
]

CRM_REPORTE_CITAS_COLUMNS = [
    'numero_cita',
    'created_time',
    'created_date',
    'status',
    'sf_order_id',
    'rol',
    'work_type_name',
    'id_am',
    'nombre',
    'telefono',
    'email',
    'espacio_cita',
    'sched_date',
    'sched_start_time',
    'sched_end_time',
    'opportunity_id',
    'opportunity_name',
    'opportunity_created_date',
    'opportunity_owner_id',
    'opportunity_owner',
    'opportunity_owner_equipo',
    'opportunity_source',
    'opportunity_source_aux',
    'opportunity_stage',
    'fecha_asignacion',
    'perf_intencion_pago',
    'perf_bc_score',
    'perf_sc_case_owner_id',
    'perf_sc_case_owner_name',
    'booker_name',
    'booker_equipo',
    'booker_equipo_operativo',
    'status_cancelacion',
    'motivo_cancelacion',
    'cancelado_por_id',
    'cancelado_por',
    'cancelado_por_equipo',
    'cancelado_por_equipo_operativo',
    'check_in',
    'check_out',
    'fecha_reagendamiento',
    'flag_dummy',
    'flag_duplicada',
    'flag_cita_agendada_comprador',
    'flag_cita_show_comprador',
    'flag_booker_origen_nulo',
    'flag_oppid_origen_nulo',
    'informacion_adicional',
    'comentarios_cita'
]
# la siguiente variable indica que columnas (relacionadas a la oportunidad) del accitas se rellenan buscando el ultimo perfilamiento del cliente cuya cita no tiene id oportunidad
CRM_REPORTE_CITAS_OPPSSCOLUMNS_RELLENAR = [
    'opportunity_id',
    'opportunity_name',
    'opportunity_created_date',
    'opportunity_owner_id',
    'opportunity_owner',
    'opportunity_owner_equipo',
    'opportunity_source',
    'opportunity_source_aux',
    'opportunity_stage',
    'fecha_asignacion',
    'perf_intencion_pago',
    'perf_bc_score'
]

REPORTE_VENTAS_COLUMNS = [
    'sf_order_id',
    'id_am_comprador',
    'fecha_de_apartado',
    'fecha_de_entrega',
    'sku',
    'vin',
    'status',
    'espacio_am',
    'tipo_de_venta',
    'monto_total',
    'monto_financiado',
    'seguro',
    'marca',
    'modelo',
    'anio',
    'garantia',
    'valor_vehiculo',
    'monto_anticipo',
    'monto_complemento',
    'monto_enganche',
    'porcentaje_comision',
    'opportunity_id',
    'opportunity_name',
    'opportunity_created_date_day',
    'opportunity_source'
]

CRM_KPIS_CITAS_COLUMNS = [
    'numero_cita',
    'created_date',
    'status',
    'sf_order_id',
    'rol',
    'work_type_name',
    'id_am',
    'nombre',
    'email',
    'espacio_cita',
    'sched_date',
    'opportunity_id',
    'opportunity_created_date',
    'opportunity_owner_equipo',
    'opportunity_source',
    'opportunity_source_aux',
    'opportunity_stage',
    'fecha_asignacion',
    'perf_intencion_pago',
    'kpi_sales_center_puc_resultado',
    'kpi_sales_center_puc_avanza',
    'booker_name',
    'booker_equipo_operativo',
    'status_cancelacion',
    'cancelado_por_equipo_operativo',
    'motivo_cancelacion',
    'flag_dummy',
    'flag_cita_agendada_comprador',
    'flag_cita_show_comprador',
    'flag_venta_finanzas',
    'fecha_de_entrega'
    ]
CRM_KPIS_VENTAS_COLUMNS = [
    'sf_order_id',
    'fecha_de_apartado',
    'fecha_de_entrega',
    'sku',
    'espacio_am',
    'tipo_de_venta',
    'monto_total',
    'monto_financiado''seguro',
    'marca',
    'modelo',
    'anio',
    'garantia',
    'valor_vehiculo',
    'monto_anticipo',
    'monto_complemento',
    'monto_enganche',
    'porcentaje_comision',
    'opportunity_id',
    'opportunity_name',
    'opportunity_created_date_day',
    'opportunity_source',
    'kpi_sales_center_puc_resultado',
    'kpi_sales_center_puc_avanza',
    'kpi_sales_center_cita_clasificacion'
]

CRM_KPIS_OPS_COLUMNS = [
    "opportunity_id",
    "opportunity_name",
    "opportunity_created_date",
    "opportunity_created_date_day",
    "fecha_asignacion",
    "opportunity_owner",
    "owner_id",
    "opportunity_owner_equipo",
    "id_am_comprador",
    "last_modified_date",
    "opportunity_source",
    "opportunity_source_aux",
    "opportunity_stage",
    "flag_caso_tomado_perf_sc",
    "asesor_caso_tomado_perf_sc",
    "equipo_asesor_caso_tomado_perf_sc",
    "fecha_asignacion_perfilamiento_sc",
    "fecha_caso_tomado_sc",
    "case_owner_name_perf_sc",
    "case_owner_id_perf_sc",
    "case_owner_equipo_perf_sc",

    "perf_bc_score",
    "perf_intencion_pago",
    "perf_contactado",
    "perf_interesado",
    "perf_comentarios",
    "perf_canal_respuesta",
    "perf_fecha_primer_contacto",
    "perf_fecha_ultimo_contacto",
 
    "numero_pedidos",
    "numero_pedidos_abiertos",
    "fecha_primer_pedido",
    "fecha_ultimo_pedido",
    "n_simulaciones_credito",
    "n_simulaciones_con_folio",
    "n_simulaciones_preaceptadas",
    "n_simulaciones_contingencia",
    "simulation_name_op",
    "created_date_sim_op",
    "tipo_credito",

    "flag_cita_agendada_oportunidad",
    "flag_cita_sin_pedido_agendada",
    "flag_cita_sin_pedido_show",
    "fecha_primera_cita_visita_comp",
    "fecha_ultima_cita_visita_comp",
    "flag_cita_show_oportunidad",
    "stage_antes_de_cierre",
    "usuario_que_cerro",
    "equipo_que_cerro",
    "fecha_cierre",
    "motivo_cierre_oportunidad",
    "detalle_motivo_cierre_oportunidad",
    "primer_booker_comprador",
    "equipo_primer_booker_comprador",

    "kpi_sales_center_flag_asignado",
    "kpi_sales_center_fecha_asignado",
    "kpi_sales_center_flag_contactado",
    "kpi_sales_center_flag_intento_contacto",
    "kpi_sales_center_fecha_contactado",
    "kpi_sales_center_flag_interesado",
    "kpi_sales_center_flag_proceso_perfilamiento",
    "kpi_sales_center_flag_perfilado",
    "kpi_sales_center_flag_perfilado_credito",
    "kpi_sales_center_flag_perfilado_contado",
    "kpi_sales_center_puc_resultado",
    "kpi_sales_center_puc_avanza",
    "kpi_sales_center_cita_clasificacion",
    "kpi_flag_cita_agendada_any",
    "kpi_flag_show_any",
    "kpi_flag_negociacion",
    "kpi_flag_formalizacion",
    "kpi_flag_ganada",
    "flag_opp_abierta",
]

ACNOTASOPP = [
    'opportunity_id',
    'created_time',
    'created_by',
    'texto',
    'numero_nota_op'
]

###### INTERACCIONES WHATSAPP (Silver Salesforce, fuera de Silver/Atlas) ######

# Relativo a 'aws-s3-reporte-atenea-usorg-nprd/data/' (ver AWS_BASE en el notebook).
# Se leen TODAS las particiones y se deja la version mas reciente de cada chat.
CRM_WHATSAPP_SILVER_PATH = "Silver/Salesforce/interaccionesWhatsapp/"
# Particion de la que se toma el esquema; las particiones sin alguna columna se rellenan con nulos.
CRM_WHATSAPP_SCHEMA_PARTITION = "year=2026/month=12/day=3/"
CRM_WHATSAPP_FECHA_INICIO = "2026-08-17"
CRM_WHATSAPP_CHAT_ORIGINS = ["iniciado entrante", "saliente desencadenado"]
CRM_WHATSAPP_AGENT_TYPES = ["agente", "bot y agente"]

CRM_REPORTE_WHATSAPP_COLUMNS = [
    "chat_transcription_id",
    "chat_end_time",
    "chat_status",
    "customer_id_commerce",
    "contact_nickname",
    "contact_name",
    "owner_full_name",
    "interaction_created_by",
    "interaction_created_date",
    "interaction_created_day",
    "chat_duration",
    "agent_type",
    "chat_origin",
    "wait_time",
    "chat_channel_and_user_concat",
    # "messaging_session_id",
    # "processing_date",
    # "year", "month", "day",
    # "flag_id",
]

###### SHEETS DE CONSUMO DEL PIPELINE CRM (PipelineCrm_enhanced) ######

# Titulo exacto del Sheet en las carpetas de consumo PROD/DEV (mismo titulo en
# ambos). El notebook los busca por nombre con list_sheets_ids_for_drive_folder.
CRM_SHEET_TITLES = {
    "catalogo_usuarios": "AcCatalogoUsuarios",
    "catalogo_scd": "AcCatalogoUsuariosSCD",
    "reporte_oportunidades": "AcOportunidadesCrm",
    "reporte_historico_oportunidades": "AcHistoricoStatusOportunidades",
    "reporte_citas": "AcCitasCrm",
    "reporte_simulaciones": "AcSimulacionesCrm",
    "reporte_ventas": "AcVentas",
    "reporte_whatsapp": "AcWhatsappInteracciones",
    "reporte_inventario": "AcInventarioFisicoSf",
}

# Sheets que viven fuera de las carpetas de consumo: no los encuentra la busqueda
# por nombre, asi que se usan por ID.
CRM_ID_REPORTE_VENTAS_FINANZAS = "1pkeOT7HHNIHQ1y9J3AcutpNz9uEJsRViu45b2rs0jR4"
# Historico de ventas (V1), no es AcVentas.
CRM_ID_ACVENTASV1 = "15QGlzFy92ptZTUAEa57f-pyub2JgQzeAKRpTewu9Rx0"

CRM_KPIS_SHEET_IDS_PROD = {
    "kpis_oportunidades": "1GsjbKFEutqoL4XoVxp0kBqgDGadXBu5iAGWMT8I3ECA",
    "kpis_citas": "1tiyvz43jLH23vTVnhCuckjEBcwT1QUAtItr0tweVylY",
    "kpis_ventas": "1zJS7t2tS4wTIpjUj2Uk-yX422rmltT2H9k_VqIOnROU",
}

CRM_KPIS_SHEET_IDS_DEV = {
    "kpis_oportunidades": "16V8mfSCTitdXphrxZvCal43cht7qobPnteGQAs8VDQ0",
    "kpis_citas": "16OaNO2YY3ViGsOYrTqwJY5qfnP-Q99GxSvkg1Ae53Sc",
    "kpis_ventas": "14yuR4k4Qbbe8ZcxCOS_wVQQNrJkQJCJyUgLHc4TwKeM",
}
