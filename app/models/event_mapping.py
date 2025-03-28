from __init__ import db

class EventMapping(db.Model):
    """Model for the table tb_lvp_event_mapping"""
    __tablename__ = 'tb_lvp_event_mapping'
    
    event_mapping_id = db.Column(db.Integer, primary_key=True, autoincrement=True)
    event_type_id = db.Column(db.Integer, nullable=True)
    mapping_version = db.Column(db.Float, nullable=True)
    mapping_sequence = db.Column(db.Integer, nullable=True)
    mapping_data_type = db.Column(db.String(150), nullable=True)
    mapping_nullable = db.Column(db.Boolean, nullable=True)
    mapping_origin_column = db.Column(db.String(150), nullable=True)
    mapping_target_table = db.Column(db.String(150), nullable=True)
    mapping_target_column = db.Column(db.String(150), nullable=True)
    mapping_target_label = db.Column(db.String(150), nullable=True)
    mapping_target_status = db.Column(db.String(150), nullable=True)
    mapping_created_by = db.Column(db.String(150), nullable=True)
    mapping_created_on = db.Column(db.TIMESTAMP, nullable=False)
