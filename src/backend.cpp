#include "backend.h"

#include <QGuiApplication>

Backend::Backend(QObject *parent) : QObject(parent) {
    if (qGuiApp)
        connect(qGuiApp, &QGuiApplication::layoutDirectionChanged, this, &Backend::rightToLeftChanged);
}

bool Backend::rightToLeft() const {
    return qGuiApp && qGuiApp->layoutDirection() == Qt::RightToLeft;
}

void Backend::primaryAction() {
    ++m_count;
    emit countChanged();
}
