#pragma once

#include <QObject>

class Backend : public QObject {
    Q_OBJECT
    Q_PROPERTY(int count READ count NOTIFY countChanged)
    Q_PROPERTY(bool rightToLeft READ rightToLeft NOTIFY rightToLeftChanged)

public:
    explicit Backend(QObject *parent = nullptr);

    int count() const { return m_count; }
    bool rightToLeft() const;
    Q_INVOKABLE void primaryAction();

signals:
    void countChanged();
    void rightToLeftChanged();

private:
    int m_count = 0;
};
